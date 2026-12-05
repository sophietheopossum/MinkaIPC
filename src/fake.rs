//! A stand-in for the compositor's IPC socket, for tests: this crate's own
//! and, through the `fake` feature, those of the apps, which turn it on as
//! a dev-dependency only. No build of `minka` has this module.
//!
//! [`Fake`] is a session to script. It listens on a socket in a directory of
//! its own under the temporary directory, never a session's, takes one
//! connection at a time, keeps every request it reads and answers each with
//! what it was given to answer with. A test makes it say lines of its own
//! (a broadcast), hang up, go away and come back. [`server`] is the bare
//! form, for a test that writes the bytes of one connection itself.
//!
//! [`until`] is how a test waits for what another thread does: it looks
//! again until the thing has happened, and never takes a sleep for it.

use std::fmt;
use std::io::{BufRead, BufReader, Write};
use std::net::Shutdown;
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
    // What a socket's address holds.
    assert!(socket.as_os_str().len() < 108, "{socket:?} is too long");
    socket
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
/// closes the socket and removes its directory.
pub struct Fake {
    /// Where it listens.
    pub socket: PathBuf,
    shared: Arc<Shared>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Fake {
    /// `answer` is given a request and returns its reply without the id
    /// (`{"result": ...}`, `{"error": ...}` or `{}`), or `None` to leave it
    /// unanswered. It runs on the fake's thread.
    pub fn new(name: &str, answer: impl Fn(&Value) -> Option<Value> + Send + 'static) -> Fake {
        let socket = place(name);
        let listener = UnixListener::bind(&socket).unwrap();
        let shared: Arc<Shared> = Arc::default();
        let theirs = shared.clone();
        let thread = thread::spawn(move || {
            let mut connection = 0;
            for stream in listener.incoming() {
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
        open.write_all(format!("{line}\n").as_bytes()).unwrap();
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
        // A fake that is dropped while away has its socket put back first:
        // the thread is only woken through the socket's name.
        let _ = std::fs::rename(self.aside(), &self.socket);
        // Wakes the thread if it is waiting for a connection.
        let _ = UnixStream::connect(&self.socket);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        cleanup(&self.socket);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{catch_unwind, AssertUnwindSafe};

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
}
