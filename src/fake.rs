//! A stand-in for the compositor's IPC socket, for tests: this crate's own
//! and, through the `fake` feature, those of the apps, which turn it on as
//! a dev-dependency only. No build of `minka` has this module.
//!
//! [`Fake`] is a session to script. It listens on a socket in a directory of
//! its own under the temporary directory, never a session's, takes one
//! connection at a time, keeps every request it reads and answers each with
//! what it was given to answer with. A test makes it say lines of its own
//! (a broadcast), hang up, go away and come back. [`Fake::at`] is the same
//! on a path the test chose, in a directory that is the test's. [`server`]
//! is the bare form, for a test that writes the bytes of one connection
//! itself.
//!
//! [`until`] is how a test waits for what another thread does: it looks
//! again until the thing has happened, and never takes a sleep for it.

use std::fmt;
use std::io::{BufRead, BufReader, Write};
use std::net::Shutdown;
use std::os::fd::OwnedFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

/// How long a test waits for something before it fails.
const PATIENCE: Duration = Duration::from_secs(10);

/// Where the test `name` has its socket: in a new, empty directory of its
/// own under the temporary directory.
fn place(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("minka-ipc-test-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let socket = dir.join("ipc.sock");
    assert_fits(&socket);
    socket
}

/// Fails the test if `socket` is longer than a socket's address holds.
fn assert_fits(socket: &Path) {
    assert!(socket.as_os_str().len() < 108, "{socket:?} is too long");
}

/// A socket in a directory of its own, answered once by `serve`.
pub fn server(
    name: &str,
    serve: impl FnOnce(UnixStream) + Send + 'static,
) -> (PathBuf, thread::JoinHandle<()>) {
    let path = place(name);
    let listener = UnixListener::bind(&path).unwrap();
    let handle = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        serve(stream);
    });
    (path, handle)
}

/// The next request on `stream`.
pub fn read_request(stream: &UnixStream) -> Value {
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

/// Removes the directory of the socket at `path`.
pub fn cleanup(path: &Path) {
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

/// Asks `done` every 2 ms until it says yes, and fails the test, naming
/// `what`, if that takes ten seconds. For what another thread does and no
/// condition variable tells of: an app's test lets what has come reach its
/// UI thread in `done` (the toolkit's `channel::pump`) and then looks.
pub fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !done() {
        assert!(Instant::now() < deadline, "waited ten seconds for {what}");
        thread::sleep(Duration::from_millis(2));
    }
}

/// What a [`Fake`] has seen, and its open connection.
#[derive(Default)]
struct Told {
    /// Every request that came, with the number of the connection it came
    /// on: 1 for the first.
    received: Vec<(usize, Value)>,
    /// The connection that is open, to write to and to hang up on.
    open: Option<UnixStream>,
}

/// What a [`Fake`] and its thread share.
#[derive(Default)]
struct Shared {
    told: Mutex<Told>,
    /// Woken when a request has come and when a connection has opened.
    news: Condvar,
    stop: AtomicBool,
}

impl Shared {
    /// Waits until `ready` says yes of what was seen so far. A test fails,
    /// naming `what`, if that takes ten seconds.
    fn wait(&self, what: &str, ready: impl Fn(&Told) -> bool) -> MutexGuard<'_, Told> {
        self.wait_within(PATIENCE, what, ready)
    }

    /// The same, for `patience` at most.
    fn wait_within(
        &self,
        patience: Duration,
        what: &str,
        ready: impl Fn(&Told) -> bool,
    ) -> MutexGuard<'_, Told> {
        let told = self.told.lock().unwrap();
        let (told, timed_out) = self
            .news
            .wait_timeout_while(told, patience, |told| !ready(told))
            .unwrap();
        if timed_out.timed_out() {
            // The lock is let go of before the test is failed. A panic that
            // held it would poison it, and the fake's `drop`, which runs as
            // that test unwinds, takes it again: a second panic there ends
            // the whole test binary, and with it every other test's result.
            drop(told);
            panic!("waited {patience:?} for {what}");
        }
        told
    }
}

/// A stand-in for the compositor: one connection at a time on a socket of
/// its own, every request kept, each answered as the test said. Dropping it
/// closes the socket and removes its directory, or, for one that listens in
/// a directory of the test's ([`Fake::at`]), the socket alone.
pub struct Fake {
    /// Where it listens.
    pub socket: PathBuf,
    shared: Arc<Shared>,
    thread: Option<thread::JoinHandle<()>>,
    /// A second handle on the listening socket, through which a drop ends
    /// the thread's wait for a connection.
    listener: Option<UnixListener>,
    /// Whether the socket's directory was made for this fake alone
    /// ([`Fake::new`]), and so goes when it does.
    own_directory: bool,
}

impl Fake {
    /// `answer` is given a request and returns its reply without the id
    /// (`{"result": ...}`, `{"error": ...}` or `{}`), or `None` to leave it
    /// unanswered. It runs on the fake's thread.
    pub fn new(name: &str, answer: impl Fn(&Value) -> Option<Value> + Send + 'static) -> Fake {
        Fake::listen(place(name), true, answer)
    }

    /// The same on `socket`: a path the test chose, in a directory that is
    /// the test's and stays so. For a socket whose path is fixed before
    /// anything listens there: a client that is started first, or a child
    /// process that takes the directory for its runtime directory. Nothing
    /// may be at the path yet. Dropping this fake removes the socket it made
    /// and nothing else, so the path is free again and the directory, with
    /// whatever else is in it, is the test's to remove. Which of the two
    /// goes first does not matter: a drop ends the fake's thread through
    /// the listening socket itself, not through its name.
    pub fn at(
        socket: impl Into<PathBuf>,
        answer: impl Fn(&Value) -> Option<Value> + Send + 'static,
    ) -> Fake {
        let socket = socket.into();
        assert_fits(&socket);
        Fake::listen(socket, false, answer)
    }

    /// Listens on `socket` and starts the thread that answers there.
    fn listen(
        socket: PathBuf,
        own_directory: bool,
        answer: impl Fn(&Value) -> Option<Value> + Send + 'static,
    ) -> Fake {
        let listener = UnixListener::bind(&socket).unwrap();
        let ours = listener.try_clone().unwrap();
        let shared: Arc<Shared> = Arc::default();
        let theirs = shared.clone();
        let thread = thread::spawn(move || {
            let mut connection = 0;
            for stream in listener.incoming() {
                // An error is the drop's doing: it shut the socket down.
                let Ok(stream) = stream else { break };
                if theirs.stop.load(Ordering::SeqCst) {
                    break;
                }
                connection += 1;
                theirs.told.lock().unwrap().open = stream.try_clone().ok();
                // Looked at again now that the connection is kept. A fake
                // dropped between the look above and this line found no
                // connection to close, and would then wait for ever for a
                // client that stays: a drop sets `stop` before it closes.
                if theirs.stop.load(Ordering::SeqCst) {
                    break;
                }
                theirs.news.notify_all();
                for line in BufReader::new(&stream).lines() {
                    let Ok(line) = line else { break };
                    let request: Value = serde_json::from_str(&line).unwrap();
                    let reply = answer(&request).map(|mut reply| {
                        reply["id"] = request["id"].clone();
                        reply
                    });
                    // Kept and answered under one lock, so a line the test
                    // says goes before the reply or after it, never into it.
                    let mut told = theirs.told.lock().unwrap();
                    told.received.push((connection, request));
                    if let (Some(reply), Some(mut open)) = (reply, told.open.as_ref()) {
                        let _ = open.write_all(format!("{reply}\n").as_bytes());
                    }
                    drop(told);
                    theirs.news.notify_all();
                }
                // The client is gone, or was hung up on: there is nothing
                // to write to until the next connection.
                theirs.told.lock().unwrap().open = None;
            }
        });
        Fake {
            socket,
            shared,
            thread: Some(thread),
            listener: Some(ours),
            own_directory,
        }
    }

    /// The requests that came so far, in order, each with the number of the
    /// connection it came on.
    pub fn received(&self) -> Vec<(usize, Value)> {
        self.shared.told.lock().unwrap().received.clone()
    }

    /// Their methods.
    pub fn methods(&self) -> Vec<String> {
        self.received()
            .iter()
            .map(|(_, request)| request["method"].as_str().unwrap().to_owned())
            .collect()
    }

    /// The requests for `method`.
    pub fn asked(&self, method: &str) -> Vec<(usize, Value)> {
        let mut received = self.received();
        received.retain(|(_, request)| request["method"] == method);
        received
    }

    /// Waits until `count` requests have come, and gives them all.
    pub fn wait_for(&self, count: usize) -> Vec<(usize, Value)> {
        let what = format!("request {count}");
        let told = self.shared.wait(&what, |told| told.received.len() >= count);
        told.received.clone()
    }

    /// Writes `line` on the connection that is open, waiting for one if
    /// none is, in one write: a line with newlines in it is as many lines,
    /// which then come to the client one after another with nothing
    /// between them.
    pub fn say(&self, line: impl fmt::Display) {
        let told = self.shared.wait("a connection", |told| told.open.is_some());
        let mut open = told.open.as_ref().expect("waited for it");
        let written = open.write_all(format!("{line}\n").as_bytes());
        // The lock is let go of before a write that failed fails the test,
        // for the reason `wait_within` gives.
        drop(told);
        written.unwrap();
    }

    /// Says a broadcast, as the compositor sends one to every client.
    pub fn broadcast(&self, event: &str, payload: Value) {
        self.say(json!({ "event": event, "payload": payload }));
    }

    /// Closes the connection that is open. The client connects again a
    /// second later, unless the fake has left.
    pub fn hang_up(&self) {
        if let Some(stream) = self.shared.told.lock().unwrap().open.take() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    /// Where the socket is kept while the session is away.
    fn aside(&self) -> PathBuf {
        self.socket.with_extension("away")
    }

    /// Ends the session, as one that is logged out of does: its socket is
    /// gone from its place, and the connection that is open closes. It
    /// stays away until [`Fake::come_back`], so a client is offline for as
    /// long as a test takes to look. The name goes first, so the client
    /// cannot connect again in between.
    pub fn leave(&self) {
        std::fs::rename(&self.socket, self.aside()).unwrap();
        self.hang_up();
    }

    /// The session is there again, as a new one after a login is: the
    /// socket is back in its place. MinkaIPC tries once a second, and what
    /// connects then is the fake's next connection.
    pub fn come_back(&self) {
        std::fs::rename(self.aside(), &self.socket).unwrap();
    }
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        self.hang_up();
        // Ends the thread's wait for a connection, and every later one: the
        // listening socket is shut down through this second handle on it,
        // and an `accept` on it then fails at once (on Linux, which is
        // where MinkaDE runs). Neither the socket's name nor its directory
        // is needed, so this holds for a fake that is away, for one whose
        // directory went first and for one whose name another has taken.
        if let Some(listener) = self.listener.take() {
            let _ = UnixStream::from(OwnedFd::from(listener)).shutdown(Shutdown::Both);
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        if self.own_directory {
            cleanup(&self.socket);
        } else {
            // The directory is the test's: only the socket made here goes,
            // under the name it has while the fake is away as well.
            let _ = std::fs::remove_file(&self.socket);
            let _ = std::fs::remove_file(self.aside());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::mpsc;

    #[test]
    fn a_wait_that_runs_out_fails_its_test_and_leaves_the_fake_whole() {
        let fake = Fake::new("fake-patience", |_| None);
        // Nothing connects and nothing asks, so the wait runs out: a panic,
        // which is how the test that waited fails.
        let waited = catch_unwind(AssertUnwindSafe(|| {
            let patience = Duration::from_millis(20);
            let ready = |told: &Told| !told.received.is_empty();
            drop(fake.shared.wait_within(patience, "request 1", ready));
        }));
        let why = waited.expect_err("the wait ran out");
        assert_eq!(
            why.downcast_ref::<String>().map(String::as_str),
            Some("waited 20ms for request 1")
        );
        // The lock was let go of first, so it is whole, and the fake can be
        // dropped, as it is while the failed test unwinds, with no second
        // panic.
        assert!(!fake.shared.told.is_poisoned());
        assert_eq!(fake.received(), []);
        drop(fake);
    }

    #[test]
    fn a_line_that_cannot_be_written_fails_its_test_and_leaves_the_fake_whole() {
        let fake = Fake::new("fake-say", |_| None);
        let client = UnixStream::connect(&fake.socket).unwrap();
        send(&client, 1, "x");
        // The fake has the connection once it has read from it.
        fake.wait_for(1);
        // The client reads no more, so a line to it cannot be written: a
        // panic, which is how the test that said it fails.
        client.shutdown(Shutdown::Read).unwrap();
        let said = catch_unwind(AssertUnwindSafe(|| fake.say("late")));
        assert!(said.is_err());
        // As for a wait that runs out: the lock was let go of first, so the
        // fake can be dropped while the failed test unwinds.
        assert!(!fake.shared.told.is_poisoned());
        drop(fake);
    }

    /// A directory of the test `name`'s own, new and empty, as the test of
    /// an app has one for a fake that listens at a path it chose.
    fn directory(name: &str) -> PathBuf {
        place(name).parent().unwrap().to_owned()
    }

    /// Sends a request for `method` on `stream`, as request `id`.
    fn send(mut stream: &UnixStream, id: u64, method: &str) {
        let request = json!({ "id": id, "method": method });
        stream.write_all(format!("{request}\n").as_bytes()).unwrap();
    }

    /// Asks for `method` on `stream`, as request `id`, and gives the reply.
    fn ask(stream: &UnixStream, id: u64, method: &str) -> Value {
        send(stream, id, method);
        // A reply is read as a request is: one line of JSON.
        read_request(stream)
    }

    #[test]
    fn a_fake_at_a_path_listens_there_and_leaves_the_directory_to_the_test() {
        // The test's directory with a file of the test's in it, and the
        // name a session's socket has in a runtime directory.
        let dir = directory("fake-at");
        std::fs::write(dir.join("theirs"), "kept").unwrap();
        let socket = dir.join("shojiwm-test.sock");
        // What the fake's thread holds for as long as it runs.
        let held = Arc::new(());
        let theirs = held.clone();
        let fake = Fake::at(&socket, move |request| {
            let _ = &theirs;
            Some(json!({ "result": request["method"] }))
        });
        assert_eq!(fake.socket, socket);

        // It listens there: what connects to that path is answered.
        let first = UnixStream::connect(&socket).unwrap();
        assert_eq!(ask(&first, 7, "one"), json!({ "id": 7, "result": "one" }));

        // It leaves: nothing is at the path, so nothing connects, and the
        // connection that was open is closed.
        fake.leave();
        assert!(!socket.exists());
        assert!(UnixStream::connect(&socket).is_err());
        let mut more = String::new();
        assert_eq!(BufReader::new(&first).read_line(&mut more).unwrap(), 0);

        // It comes back to the same path, and what connects then is its
        // second connection.
        fake.come_back();
        let second = UnixStream::connect(&socket).unwrap();
        assert_eq!(ask(&second, 8, "two"), json!({ "id": 8, "result": "two" }));
        assert_eq!(
            fake.received(),
            [
                (1, json!({ "id": 7, "method": "one" })),
                (2, json!({ "id": 8, "method": "two" })),
            ]
        );

        // Dropped: its connection is closed and its thread has ended, which
        // is when what the thread held is let go of. The socket it made is
        // gone and the path is free. The directory is still there, holding
        // what the test put in it and nothing else.
        drop(fake);
        assert_eq!(BufReader::new(&second).read_line(&mut more).unwrap(), 0);
        assert_eq!(Arc::strong_count(&held), 1);
        assert!(!socket.exists());
        let left: Vec<_> = std::fs::read_dir(&dir)
            .expect("the test's directory is still there")
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(left, ["theirs"]);
        assert_eq!(std::fs::read_to_string(dir.join("theirs")).unwrap(), "kept");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_fake_whose_directory_went_first_is_dropped_all_the_same() {
        // Once while it waits for a connection, once with one open.
        for (name, connected) in [("fake-gone-waiting", false), ("fake-gone-open", true)] {
            let dir = directory(name);
            // What the fake's thread holds for as long as it runs.
            let held = Arc::new(());
            let theirs = held.clone();
            let fake = Fake::at(dir.join("shojiwm-test.sock"), move |_| {
                let _ = &theirs;
                None
            });
            let client = connected.then(|| {
                let client = UnixStream::connect(&fake.socket).unwrap();
                send(&client, 1, "x");
                // The fake has the connection once it has read from it.
                fake.wait_for(1);
                client
            });
            // The test's directory goes while the fake still listens in it,
            // as when the two are dropped in the wrong order, and the
            // socket's name goes with it. A drop that woke the fake's
            // thread through that name could not, and waited for ever.
            std::fs::remove_dir_all(&dir).unwrap();
            // Dropped on a thread of its own, so that a drop that waits for
            // ever fails this test where it would otherwise never end.
            let (done, dropped) = mpsc::channel();
            thread::spawn(move || {
                drop(fake);
                let _ = done.send(());
            });
            dropped.recv_timeout(PATIENCE).expect("the drop came back");
            // The fake's thread has ended with it: none is left behind to
            // wait until the test binary ends.
            assert_eq!(Arc::strong_count(&held), 1);
            drop(client);
        }
    }
}
