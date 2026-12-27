//! A child process spoken to over its stdio: NDJSON in both directions, in
//! the wire format of the compositor's socket (see the top of the crate).
//! MinkaSyu's window talks to its update core this way, and MinkaLedger's
//! core speaks the same on its stdio: each is the app's own binary, run
//! under another name ([`program`]).
//!
//! As with the socket, nothing here polls, and reading never makes a
//! render loop wait for the child. A thread reads the child's stdout and
//! hands each broadcast and each reply, as its line arrives, and at the
//! end the child's exit, to the sink the [`Client`] was made with: a
//! closure that passes the [`Event`] on to the thread the client lives on
//! (an app's sink sends into its toolkit's channel to the UI thread),
//! which gives it to [`Client::handle`]. This crate never names a toolkit.
//!
//! Writing can wait: a request is written by the caller's own thread, and
//! that write waits while the child's pipe is full. A caller with
//! something large to send gives the child a path to read it from instead.
//!
//! The client is the bookkeeping, a plain value of that one thread. A
//! request gets an id and a callback, and the reply with that id settles
//! it. Once the child's thread has seen the end of its stdout, a request
//! is answered at once with [`Answer::NotSent`]: nothing is kept to be
//! sent later, since a request sent again could be one the child had
//! already acted on. The exit reaches [`Client::handle`] after that, and
//! there every request the child has not answered is answered with
//! [`Answer::Exited`]. The caller words those answers for its user, and
//! decides whether to [`Client::start`] a child again. Each start has a
//! generation, and what an earlier child still says is dropped by it.
//!
//! The child is a plain [`std::process::Child`] that is never signalled.
//! Closing the client ([`Client::close`], or dropping it) closes the
//! child's stdin, and a core that reads to the end of its input finishes
//! the request in hand and exits by itself. Its thread waits for it, so no
//! child is left a zombie while the app runs.
//!
//! A program the app starts and does not speak to (a notification, another
//! app's window, a link in the browser) is started with [`detach`], which
//! waits for it the same way.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{self, BufRead, BufReader, Write};
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, PoisonError};
use std::thread;

use serde_json::{json, Value};

use crate::IpcEvent;

/// What a child's threads hand to the sink.
#[derive(Debug, PartialEq)]
pub struct Event {
    /// Which child it comes from: the [`Client::generation`] of its start.
    pub generation: u64,
    pub what: What,
}

/// What a child said or did.
#[derive(Debug, PartialEq)]
pub enum What {
    /// A line of its stdout with an `"event"`.
    Broadcast { event: String, payload: Value },
    /// A line of its stdout with an `"id"`: its `"result"`, or the value of
    /// its `"error"`.
    Reply { id: u64, result: Result<Value, Value> },
    /// A line of its stderr, for a client made with [`Stderr::Lines`].
    Stderr(String),
    /// Its stdout has ended, and it has been waited for. This is the last
    /// event of a child, and every line of its stderr comes before it.
    Exited,
}

/// What [`Client::handle`] leaves to its caller.
#[derive(Debug, PartialEq)]
pub enum News {
    /// The child said something nobody asked for.
    Broadcast { event: String, payload: Value },
    /// A line the child wrote to its stderr.
    Stderr(String),
    /// The child has exited. The requests it had not answered have each
    /// been answered with [`Answer::Exited`] already.
    Exited,
}

/// How a request ended, for its callback.
#[derive(Debug, PartialEq)]
pub enum Answer {
    /// The child answered: its `"result"`, or the value of its `"error"`.
    Reply(Result<Value, Value>),
    /// Nothing was sent: no child is running, or the write to it failed.
    NotSent,
    /// It was sent, and the child exited (or another was started in its
    /// place) before it answered.
    Exited,
}

/// What becomes of the child's stderr.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stderr {
    /// It is left as the caller's [`Command`] has it: the app's own, unless
    /// the command says otherwise.
    Untouched,
    /// It is piped, and each line is handed to the sink as
    /// [`What::Stderr`]: for an app that shows its user why a child gave
    /// up. The child's exit is then told once its stderr has ended too, so
    /// this is not for a child that leaves its stderr to a process which
    /// outlives it.
    Lines,
}

/// The program of a child that is the app's own binary under another name:
/// `overridden`, the value of the variable that names another program, when
/// it is set and not empty, else this binary run as `name`. MinkaDE's one
/// binary picks the app by the name it was started as, and /proc/self/exe
/// is the build that runs even after an upgrade replaced the file, so a
/// child started again speaks its parent's protocol. The caller adds the
/// arguments.
pub fn program(overridden: Option<OsString>, name: &str) -> Command {
    use std::os::unix::process::CommandExt;
    match overridden.filter(|v| !v.is_empty()) {
        Some(program) => Command::new(program),
        None => {
            let mut own = Command::new("/proc/self/exe");
            own.arg0(name);
            own
        }
    }
}

/// Starts a program the app does not speak to, and leaves it to run: with no
/// stdio, in a process group of its own (a signal sent to the app's group is
/// not for it), and with a thread that waits for it, so that it is not left
/// a zombie for as long as the app runs. A shell that runs for days starts
/// many of these. The caller builds the command, and gets the child's pid.
pub fn detach(command: &mut Command) -> io::Result<u32> {
    start_and_wait(command.stderr(Stdio::null()))
}

/// [`detach`], but what the program writes to its stderr goes where the
/// app's own does, which is the app's log: for a program whose own words
/// are worth reading there when it fails, as `kill`'s are to MinkaMon.
pub fn detach_logged(command: &mut Command) -> io::Result<u32> {
    start_and_wait(command.stderr(Stdio::inherit()))
}

fn start_and_wait(command: &mut Command) -> io::Result<u32> {
    use std::os::unix::process::CommandExt;
    let mut child = command
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()?;
    let pid = child.id();
    // Without the thread the child still runs, and is a zombie after it ends.
    let _ = thread::Builder::new()
        .name("minka-reap".into())
        .spawn(move || {
            let _ = child.wait();
        });
    Ok(pid)
}

type Callback = Box<dyn FnOnce(Answer)>;
type Sink = dyn Fn(Event) + Send + Sync;

/// A child's stdin, shared by the client, which writes to it, and the
/// child's thread, which closes it when the child's stdout has ended. Empty
/// once closed.
type Stdin = Arc<Mutex<Option<ChildStdin>>>;

fn lock(stdin: &Stdin) -> MutexGuard<'_, Option<ChildStdin>> {
    stdin.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A child and the requests it has not answered yet. See the top of this
/// file. It belongs to one thread, and its callbacks run there.
pub struct Client {
    /// The name of the thread that reads a child's stdout.
    name: String,
    stderr: Stderr,
    sink: Arc<Sink>,
    /// The stdin of the child that was started last.
    stdin: RefCell<Stdin>,
    /// Counts the starts. Events of an earlier child are dropped by it.
    generation: Cell<u64>,
    /// Whether the child of this generation was started and has not been
    /// seen to exit.
    running: Cell<bool>,
    /// Whether [`Client::start`] is at work. It refuses a call from a
    /// callback it runs itself.
    starting: Cell<bool>,
    /// Never reused, across children either.
    next_id: Cell<u64>,
    /// The callbacks of the requests the child has yet to answer, by id.
    pending: RefCell<BTreeMap<u64, Callback>>,
}

impl Client {
    /// A client with no child yet. `name` names the thread that will read a
    /// child's stdout. `sink` is called on that thread (and, with
    /// [`Stderr::Lines`], on a second one that reads stderr), so it does no
    /// more than hand the event on to the thread this client lives on.
    pub fn new(name: &str, stderr: Stderr, sink: impl Fn(Event) + Send + Sync + 'static) -> Client {
        Client {
            name: name.to_string(),
            stderr,
            sink: Arc::new(sink),
            stdin: RefCell::default(),
            generation: Cell::new(0),
            running: Cell::new(false),
            starting: Cell::new(false),
            next_id: Cell::new(1),
            pending: RefCell::default(),
        }
    }

    /// Starts `command` as the child, with its stdin and stdout piped. The
    /// program, its arguments and its environment are the caller's, and so
    /// is its stderr unless this client was made with [`Stderr::Lines`].
    ///
    /// Each call is a new generation, counted whether or not the child
    /// could be started. A child of the generation before that still runs
    /// is let go as [`Client::close`] lets it go, and the requests it had
    /// not answered are answered with [`Answer::Exited`].
    ///
    /// It may be called from the callback of a request that
    /// [`Client::handle`] is answering at an exit: the callback's child
    /// runs on, and `handle` returns no exit for its caller to act on. A
    /// call from a callback that this function is answering is refused
    /// ([`io::ErrorKind::ResourceBusy`]) and starts nothing, since this
    /// call's child is about to take that one's place.
    pub fn start(&self, mut command: Command) -> io::Result<()> {
        // A callback that is answered below may call this again. Its child
        // would be replaced before it had run, and a callback that asked
        // again each time would keep that going, one child a round.
        if self.starting.replace(true) {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "a child is being started already",
            ));
        }
        let _starting = Reset(&self.starting);
        self.close();
        self.running.set(false);
        self.abandon();
        let generation = self.generation.get() + 1;
        self.generation.set(generation);

        command.stdin(Stdio::piped()).stdout(Stdio::piped());
        if self.stderr == Stderr::Lines {
            command.stderr(Stdio::piped());
        }
        // The thread is there before the child is, so that no child is
        // started which nothing would read from and wait for.
        let (give, given) = mpsc::channel::<Started>();
        let stdin = Stdin::default();
        let (name, theirs, sink) = (self.name.clone(), Arc::clone(&stdin), Arc::clone(&self.sink));
        thread::Builder::new().name(self.name.clone()).spawn(move || {
            // Nothing is given when the child could not be started.
            if let Ok(started) = given.recv() {
                read(started, &name, &theirs, &|what| sink(Event { generation, what }));
            }
        })?;
        let mut child = command.spawn()?;
        *lock(&stdin) = child.stdin.take();
        *self.stdin.borrow_mut() = stdin;
        let stdout = child.stdout.take();
        let stderr = if self.stderr == Stderr::Lines { child.stderr.take() } else { None };
        let _ = give.send(Started { child, stdout, stderr });
        self.running.set(true);
        Ok(())
    }

    /// How many times [`Client::start`] was called: the generation of the
    /// child that was started last.
    pub fn generation(&self) -> u64 {
        self.generation.get()
    }

    /// One request to the child. `on_answer` is called at most once, on
    /// this thread: with the child's reply when [`Client::handle`] is
    /// given it, with [`Answer::Exited`] if the child exits first, or here
    /// and now with [`Answer::NotSent`] when no child is running or the
    /// write fails. A request stays unanswered if the child neither
    /// answers it nor ends, if the client is dropped while it waits, or if
    /// the callback of one before it panics while those that wait are
    /// being answered with [`Answer::Exited`].
    pub fn request(&self, method: &str, params: Value, on_answer: impl FnOnce(Answer) + 'static) {
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let mut line = json!({ "id": id, "method": method, "params": params }).to_string();
        line.push('\n');
        let written = lock(&self.stdin.borrow()).as_mut().is_some_and(|stdin| {
            stdin.write_all(line.as_bytes()).and_then(|_| stdin.flush()).is_ok()
        });
        if written {
            self.pending.borrow_mut().insert(id, Box::new(on_answer));
        } else {
            on_answer(Answer::NotSent);
        }
    }

    /// Takes an event the sink was handed, on the thread this client lives
    /// on. A reply runs the callback of its request, if one waits for that
    /// id. An exit answers every request that waits, in the order they were
    /// made. A broadcast, a line of stderr and the exit itself are returned
    /// for the caller to act on, the exit only if no callback it ran has
    /// called [`Client::start`] meanwhile. An event of an earlier child, or
    /// one that comes after its child's exit, is dropped.
    pub fn handle(&self, event: Event) -> Option<News> {
        if event.generation != self.generation.get() || !self.running.get() {
            return None;
        }
        match event.what {
            What::Broadcast { event, payload } => Some(News::Broadcast { event, payload }),
            What::Stderr(line) => Some(News::Stderr(line)),
            What::Reply { id, result } => {
                // Taken out before it is called: a callback may well send
                // the next request.
                let callback = self.pending.borrow_mut().remove(&id);
                if let Some(callback) = callback {
                    callback(Answer::Reply(result));
                }
                None
            }
            What::Exited => {
                self.running.set(false);
                self.close();
                self.abandon();
                // A callback that was answered just now may have called
                // `start`: this is then the exit of an earlier child, and
                // no news to act on.
                (self.generation.get() == event.generation).then_some(News::Exited)
            }
        }
    }

    /// Closes the child's stdin, which is how a child is told to end: it is
    /// not signalled. What it still answers is handled as before, and its
    /// exit is told when it comes. A request made from now on is not sent.
    pub fn close(&self) {
        lock(&self.stdin.borrow()).take();
    }

    /// Answers every request that waits with [`Answer::Exited`], in the
    /// order they were made. They are taken out first: a callback may make
    /// a request of its own.
    fn abandon(&self) {
        let orphans = std::mem::take(&mut *self.pending.borrow_mut());
        for (_, callback) in orphans {
            callback(Answer::Exited);
        }
    }
}

/// Puts a flag back when it goes out of scope, by a panic as well.
struct Reset<'a>(&'a Cell<bool>);

impl Drop for Reset<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

impl Drop for Client {
    /// The child's thread holds its stdin too, so it is closed here by
    /// hand: a client that goes away lets its child end.
    fn drop(&mut self) {
        self.close();
    }
}

/// A child that was started, for the thread that reads from it.
struct Started {
    child: Child,
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
}

/// The work of a child's thread, named `name`: every broadcast and reply on
/// its stdout is told as its line comes, then the child is waited for, and
/// its exit is told last. A line that is not JSON, or is neither a
/// broadcast nor a reply, is passed over, and one that is not UTF-8 ends
/// the reading as the end of the pipe does.
fn read(started: Started, name: &str, stdin: &Stdin, tell: &(dyn Fn(What) + Sync)) {
    let Started { mut child, stdout, stderr } = started;
    thread::scope(|scope| {
        if let Some(stderr) = stderr {
            // If this thread cannot be started the pipe is closed, and the
            // child's notes are lost.
            let _ = thread::Builder::new().name(format!("{name}-err")).spawn_scoped(scope, move || {
                for line in BufReader::new(stderr).lines() {
                    let Ok(line) = line else { break };
                    tell(What::Stderr(line));
                }
            });
        }
        if let Some(stdout) = stdout {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                match crate::parse_line(&line) {
                    Some(IpcEvent::Broadcast { event, payload }) => {
                        tell(What::Broadcast { event, payload });
                    }
                    Some(IpcEvent::Response { id, result }) => tell(What::Reply { id, result }),
                    _ => {}
                }
            }
        }
        // No answer can come any more. A child that only closed its stdout
        // ends when its stdin is closed, and one that has ended is reaped.
        lock(stdin).take();
        let _ = child.wait();
        // Leaving the scope waits for the thread on stderr, so every line
        // of it is told before the exit.
    });
    tell(What::Exited);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake::{Scratch, until};
    use std::path::{Path, PathBuf};
    use std::rc::Rc;
    use std::sync::mpsc::Receiver;
    use std::time::Duration;

    /// How long a test waits for a child's next event before it fails.
    const PATIENCE: Duration = Duration::from_secs(20);

    #[test]
    fn a_detached_child_leads_its_own_group_and_is_waited_for() {
        let pid = detach(Command::new("sh").args(["-c", "sleep 0.3"])).expect("sh starts");
        // The process group is the third field after the name in brackets.
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).expect("it is running");
        let after_name = stat.rsplit(')').next().expect("a name in brackets");
        assert_eq!(
            after_name.split_whitespace().nth(2),
            Some(pid.to_string().as_str())
        );
        let stderr = std::fs::read_link(format!("/proc/{pid}/fd/2")).expect("its stderr");
        assert_eq!(stderr, Path::new("/dev/null"));
        // A child nobody waits for stays in /proc, as a zombie, after it ends.
        crate::fake::until("the detached child to be waited for", || {
            !Path::new(&format!("/proc/{pid}")).exists()
        });
    }

    #[test]
    fn a_logged_child_writes_its_errors_where_the_app_does() {
        let pid = detach_logged(Command::new("sh").args(["-c", "sleep 0.3"])).expect("sh starts");
        let stderr = std::fs::read_link(format!("/proc/{pid}/fd/2")).expect("its stderr");
        let ours = std::fs::read_link("/proc/self/fd/2").expect("this test's stderr");
        assert_eq!(stderr, ours);
        let stdout = std::fs::read_link(format!("/proc/{pid}/fd/1")).expect("its stdout");
        assert_eq!(stdout, Path::new("/dev/null"));
        crate::fake::until("the logged child to be waited for", || {
            !Path::new(&format!("/proc/{pid}")).exists()
        });
    }

    #[test]
    fn a_program_that_is_not_there_is_an_error_to_the_caller() {
        assert!(detach(&mut Command::new("/nonexistent/minka-no-such-program")).is_err());
    }

    /// Answers every request with the method it names, until its stdin ends.
    const ECHO: &str = r#"
while IFS= read -r line; do answer "$line" "\"$(method_of "$line")\""; done
"#;

    /// A fake child: a /bin/sh script that starts with the fake's helpers
    /// (`fake::SCRIPT_HELPERS`: `answer LINE RESULT` answers the request on
    /// LINE with RESULT, which is JSON, and `method_of LINE` is the method
    /// that request names), in a directory of its own under the temporary
    /// directory, removed with it.
    struct Fake {
        dir: Scratch,
    }

    impl Fake {
        fn new(name: &str, script: &str) -> Fake {
            let dir = Scratch::new("minka-ipc-child", name);
            crate::fake::script(&dir.0, "child.sh", script);
            Fake { dir }
        }

        /// Runs the script, in its directory.
        fn command(&self) -> Command {
            let mut command = crate::fake::sh(&self.dir.0.join("child.sh"));
            command.current_dir(&self.dir.0);
            command
        }
    }

    /// A client whose sink keeps every event for the test.
    fn client(stderr: Stderr) -> (Client, Receiver<Event>) {
        let (tx, rx) = mpsc::channel();
        let client = Client::new("minka-ipc-test", stderr, move |event| {
            let _ = tx.send(event);
        });
        (client, rx)
    }

    /// The next event of a child. A test fails if none comes in time.
    fn next(events: &Receiver<Event>) -> Event {
        events.recv_timeout(PATIENCE).expect("an event from the fake child")
    }

    /// Hands the next event to the client, and returns what it left.
    fn step(client: &Client, events: &Receiver<Event>) -> Option<News> {
        client.handle(next(events))
    }

    /// Every answer a test's callbacks were given, in the order they ran,
    /// each with the method of its request.
    type Answers = Rc<RefCell<Vec<(&'static str, Answer)>>>;

    fn ask(client: &Client, answers: &Answers, method: &'static str) {
        let answers = Rc::clone(answers);
        client.request(method, Value::Null, move |answer| {
            answers.borrow_mut().push((method, answer));
        });
    }

    /// Asks `first`, and from its callback, once that is answered, `then`.
    fn ask_then(client: &Rc<Client>, answers: &Answers, first: &'static str, then: &'static str) {
        let (again, theirs) = (Rc::clone(client), Rc::clone(answers));
        client.request(first, Value::Null, move |answer| {
            theirs.borrow_mut().push((first, answer));
            ask(&again, &theirs, then);
        });
    }

    fn said(method: &'static str, result: Value) -> (&'static str, Answer) {
        (method, Answer::Reply(Ok(result)))
    }

    fn waiting(client: &Client) -> usize {
        client.pending.borrow().len()
    }

    fn proc_of(pid: u64) -> PathBuf {
        Path::new("/proc").join(pid.to_string())
    }

    #[test]
    fn a_reply_reaches_the_callback_of_its_id_and_no_other() {
        // Only "wanted" is answered, and an error is an answer too.
        let fake = Fake::new(
            "one-id",
            r#"
while IFS= read -r line; do
    case $(method_of "$line") in
        wanted) answer "$line" '{"n":2}' ;;
        refused) printf '{"id":%s,"error":{"code":"no","message":"not that"}}\n' "$(id_of "$line")" ;;
    esac
done
"#,
        );
        let (client, events) = client(Stderr::Untouched);
        let answers = Answers::default();
        client.start(fake.command()).unwrap();
        ask(&client, &answers, "first");
        ask(&client, &answers, "wanted");
        ask(&client, &answers, "third");
        assert_eq!(waiting(&client), 3);

        let reply = next(&events);
        assert_eq!(
            reply,
            Event { generation: 1, what: What::Reply { id: 2, result: Ok(json!({ "n": 2 })) } }
        );
        assert_eq!(client.handle(reply), None);
        assert_eq!(*answers.borrow(), [said("wanted", json!({ "n": 2 }))]);
        assert_eq!(waiting(&client), 2);

        ask(&client, &answers, "refused");
        assert_eq!(step(&client, &events), None);
        assert_eq!(
            answers.borrow()[1],
            ("refused", Answer::Reply(Err(json!({ "code": "no", "message": "not that" }))))
        );
        assert_eq!(answers.borrow().len(), 2);
        assert_eq!(waiting(&client), 2);
    }

    #[test]
    fn replies_in_another_order_than_the_requests_each_find_their_own() {
        let fake = Fake::new(
            "order",
            r#"
IFS= read -r first
IFS= read -r second
IFS= read -r third
answer "$third" "\"$(method_of "$third")\""
answer "$first" "\"$(method_of "$first")\""
answer "$second" "\"$(method_of "$second")\""
"#,
        );
        let (client, events) = client(Stderr::Untouched);
        let answers = Answers::default();
        client.start(fake.command()).unwrap();
        for method in ["a", "b", "c"] {
            ask(&client, &answers, method);
        }
        for _ in 0..3 {
            assert_eq!(step(&client, &events), None);
        }
        assert_eq!(
            *answers.borrow(),
            [said("c", json!("c")), said("a", json!("a")), said("b", json!("b"))]
        );
        assert_eq!(step(&client, &events), Some(News::Exited));
        assert_eq!(answers.borrow().len(), 3);
    }

    #[test]
    fn an_exit_answers_every_request_that_waits_once() {
        // Takes three requests, answers the second and exits.
        let fake = Fake::new(
            "exit",
            r#"
IFS= read -r first
IFS= read -r second
IFS= read -r third
answer "$second" '"done"'
exit 3
"#,
        );
        let (client, events) = client(Stderr::Untouched);
        let answers = Answers::default();
        client.start(fake.command()).unwrap();
        for method in ["a", "b", "c"] {
            ask(&client, &answers, method);
        }
        assert_eq!(step(&client, &events), None);
        assert_eq!(*answers.borrow(), [said("b", json!("done"))]);

        let exit = next(&events);
        assert_eq!(exit, Event { generation: 1, what: What::Exited });
        // The child is gone already, though the client has yet to be told:
        // this request is not written to a pipe nobody reads.
        ask(&client, &answers, "d");
        assert_eq!(answers.borrow()[1], ("d", Answer::NotSent));

        assert_eq!(client.handle(exit), Some(News::Exited));
        assert_eq!(
            answers.borrow()[2..],
            [("a", Answer::Exited), ("c", Answer::Exited)],
            "in the order they were made"
        );
        assert_eq!(waiting(&client), 0);

        // Told twice, the exit is nothing the second time.
        assert_eq!(client.handle(Event { generation: 1, what: What::Exited }), None);
        assert_eq!(answers.borrow().len(), 4);
    }

    #[test]
    fn what_an_earlier_child_says_is_dropped() {
        let gone = Fake::new("earlier-gone", "exit 0\n");
        let echo = Fake::new("earlier-echo", ECHO);
        let (client, events) = client(Stderr::Untouched);
        let answers = Answers::default();
        client.start(gone.command()).unwrap();
        assert_eq!(step(&client, &events), Some(News::Exited));

        client.start(echo.command()).unwrap();
        assert_eq!(client.generation(), 2);
        ask(&client, &answers, "real");
        let real = next(&events);
        assert_eq!(
            real,
            Event { generation: 2, what: What::Reply { id: 1, result: Ok(json!("real")) } }
        );

        // The first child's, with the id the second child's request has.
        let stale = |what| Event { generation: 1, what };
        assert_eq!(client.handle(stale(What::Reply { id: 1, result: Ok(json!("stale")) })), None);
        assert_eq!(client.handle(stale(What::Exited)), None);
        let broadcast = What::Broadcast { event: "state".into(), payload: Value::Null };
        assert_eq!(client.handle(stale(broadcast)), None);
        assert_eq!(client.handle(stale(What::Stderr("late".into()))), None);
        assert!(answers.borrow().is_empty(), "nothing was answered by them");
        assert_eq!(waiting(&client), 1);

        assert_eq!(client.handle(real), None);
        assert_eq!(*answers.borrow(), [said("real", json!("real"))]);
    }

    #[test]
    fn a_request_after_the_exit_is_answered_at_once_and_nothing_is_kept() {
        // Answers each request with how many it has read.
        let counting = r#"
n=0
while IFS= read -r line; do n=$((n + 1)); answer "$line" "$n"; done
"#;
        let fake = Fake::new("after-exit", counting);
        let (client, events) = client(Stderr::Untouched);
        let answers = Answers::default();
        client.start(fake.command()).unwrap();
        ask(&client, &answers, "before");
        assert_eq!(step(&client, &events), None);
        client.close();
        assert_eq!(step(&client, &events), Some(News::Exited));

        // Answered before `request` returns, with no event to wait for.
        ask(&client, &answers, "late");
        ask(&client, &answers, "later");
        assert_eq!(
            *answers.borrow(),
            [said("before", json!(1)), ("late", Answer::NotSent), ("later", Answer::NotSent)]
        );
        assert_eq!(waiting(&client), 0);

        // And a child started again is not sent them: its first request is
        // the first it reads.
        client.start(fake.command()).unwrap();
        ask(&client, &answers, "fresh");
        assert_eq!(step(&client, &events), None);
        assert_eq!(answers.borrow()[3], said("fresh", json!(1)));
    }

    #[test]
    fn a_line_that_is_not_a_message_is_passed_over() {
        let fake = Fake::new(
            "not-json",
            r#"
echo 'not json at all'
echo
echo '   '
echo '{"neither":"a broadcast nor a reply"}'
echo '[1,2]'
echo '{"id":"seven","result":1}'
echo '{"event":"ready","payload":{"n":1}}'
"#,
        );
        let (client, events) = client(Stderr::Untouched);
        client.start(fake.command()).unwrap();
        assert_eq!(
            step(&client, &events),
            Some(News::Broadcast { event: "ready".into(), payload: json!({ "n": 1 }) })
        );
        assert_eq!(step(&client, &events), Some(News::Exited));
    }

    #[test]
    fn a_long_line_arrives_whole() {
        const LENGTH: usize = 1 << 20;
        let fake = Fake::new("long", "IFS= read -r line\ncat long.json\n");
        let long = "0123456789abcdef".repeat(LENGTH / 16);
        let line = format!("{}\n", json!({ "id": 1, "result": long }));
        std::fs::write(fake.dir.0.join("long.json"), line).unwrap();

        let (client, events) = client(Stderr::Untouched);
        let answers = Answers::default();
        client.start(fake.command()).unwrap();
        ask(&client, &answers, "long");
        assert_eq!(step(&client, &events), None);
        let answers = answers.borrow();
        let ("long", Answer::Reply(Ok(Value::String(got)))) = &answers[0] else {
            panic!("not the long answer");
        };
        assert_eq!(got.len(), LENGTH);
        assert!(*got == long, "the text is the one that was sent");
    }

    /// Says its pid, reads its stdin to the end and says goodbye: what it
    /// cannot say if a signal ends it.
    const PATIENT: &str = r#"
printf '{"event":"pid","payload":%s}\n' "$$"
while IFS= read -r line; do :; done
echo '{"event":"bye","payload":null}'
"#;

    /// The pid a [`PATIENT`] child says first.
    fn pid_of(client: &Client, events: &Receiver<Event>) -> u64 {
        match step(client, events) {
            Some(News::Broadcast { event, payload }) if event == "pid" => payload.as_u64().unwrap(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn closing_lets_a_child_that_waits_on_its_stdin_end_and_it_is_reaped() {
        let fake = Fake::new("close", PATIENT);
        let (client, events) = client(Stderr::Untouched);
        client.start(fake.command()).unwrap();
        let pid = pid_of(&client, &events);
        assert!(proc_of(pid).exists(), "it runs, waiting for a line");

        client.close();
        let bye = News::Broadcast { event: "bye".into(), payload: Value::Null };
        assert_eq!(step(&client, &events), Some(bye), "it ended by itself");
        assert_eq!(step(&client, &events), Some(News::Exited));
        // A child that was not waited for stays in /proc as a zombie.
        assert!(!proc_of(pid).exists(), "and it was waited for");
    }

    #[test]
    fn dropping_the_client_closes_it() {
        let fake = Fake::new("drop", PATIENT);
        let (client, events) = client(Stderr::Untouched);
        client.start(fake.command()).unwrap();
        let pid = pid_of(&client, &events);

        drop(client);
        let bye = What::Broadcast { event: "bye".into(), payload: Value::Null };
        assert_eq!(next(&events), Event { generation: 1, what: bye });
        assert_eq!(next(&events), Event { generation: 1, what: What::Exited });
        assert!(!proc_of(pid).exists());
    }

    #[test]
    fn starting_again_lets_the_child_before_go() {
        let patient = Fake::new("again-patient", PATIENT);
        let echo = Fake::new("again-echo", ECHO);
        let (client, events) = client(Stderr::Untouched);
        let answers = Answers::default();
        client.start(patient.command()).unwrap();
        let pid = pid_of(&client, &events);
        ask(&client, &answers, "unanswered");

        client.start(echo.command()).unwrap();
        assert_eq!(*answers.borrow(), [("unanswered", Answer::Exited)]);
        ask(&client, &answers, "next");
        // The first child ends at the end of its stdin, and what it says
        // on the way is an earlier child's. The echo answers meanwhile.
        let mut exited = false;
        while !exited || answers.borrow().len() < 2 {
            let event = next(&events);
            exited |= event == Event { generation: 1, what: What::Exited };
            assert_eq!(client.handle(event), None);
        }
        assert!(!proc_of(pid).exists());
        assert_eq!(answers.borrow()[1], said("next", json!("next")));
    }

    #[test]
    fn a_start_from_a_callback_that_start_runs_is_refused() {
        let first = Fake::new("nested-first", PATIENT);
        let inner = Fake::new("nested-inner", PATIENT);
        // Says its pid, then answers as ECHO does.
        let last = Fake::new(
            "nested-last",
            r#"
printf '{"event":"pid","payload":%s}\n' "$$"
while IFS= read -r line; do answer "$line" "\"$(method_of "$line")\""; done
"#,
        );
        let (client, events) = client(Stderr::Untouched);
        let client = Rc::new(client);
        let answers = Answers::default();
        client.start(first.command()).unwrap();
        let first_pid = pid_of(&client, &events);

        // "It ended before it answered: start it again, and ask again."
        let refused = Rc::new(Cell::new(None));
        let (again, theirs, heard, command) =
            (Rc::clone(&client), Rc::clone(&answers), Rc::clone(&refused), inner.command());
        client.request("x", Value::Null, move |answer| {
            theirs.borrow_mut().push(("x", answer));
            heard.set(again.start(command).err().map(|error| error.kind()));
            ask(&again, &theirs, "y");
        });
        client.start(last.command()).unwrap();
        // The callback's start was refused and started nothing, so what it
        // asked next had no child to go to.
        assert_eq!(refused.get(), Some(io::ErrorKind::ResourceBusy));
        assert_eq!(*answers.borrow(), [("x", Answer::Exited), ("y", Answer::NotSent)]);
        assert_eq!((client.generation(), waiting(&client)), (2, 0));

        // The first child ends at the end of its stdin and is waited for.
        // The last one answers meanwhile, and there is no third to speak.
        ask(&client, &answers, "z");
        let mut last_pid = None;
        let mut first_exited = false;
        while !first_exited || answers.borrow().len() < 3 {
            let event = next(&events);
            let generation = event.generation;
            assert!(generation <= 2, "a third child: {event:?}");
            match &event.what {
                What::Broadcast { event: name, payload } if name == "pid" && generation == 2 => {
                    last_pid = payload.as_u64();
                }
                What::Exited => {
                    assert_eq!(generation, 1, "the last child runs on");
                    first_exited = true;
                }
                _ => {}
            }
            let news = client.handle(event);
            assert!(generation == 2 || news.is_none(), "{news:?} of child {generation}");
        }
        assert!(!proc_of(first_pid).exists());
        assert!(proc_of(last_pid.expect("the last said its pid")).exists(), "one child runs");
        assert_eq!(answers.borrow()[2], said("z", json!("z")));
        assert_eq!(answers.borrow().len(), 3, "each request was answered once");

        // The refusal ended with the call it was made in.
        client.start(inner.command()).unwrap();
        assert_eq!(client.generation(), 3);
    }

    #[test]
    fn an_exit_whose_callback_starts_a_child_is_no_news() {
        // Takes a request and ends without answering it.
        let gone = Fake::new("restarted-gone", "IFS= read -r line\n");
        let echo = Fake::new("restarted-echo", ECHO);
        let (client, events) = client(Stderr::Untouched);
        let client = Rc::new(client);
        let answers = Answers::default();
        client.start(gone.command()).unwrap();
        let (again, theirs, command) = (Rc::clone(&client), Rc::clone(&answers), echo.command());
        client.request("x", Value::Null, move |answer| {
            theirs.borrow_mut().push(("x", answer));
            again.start(command).unwrap();
            ask(&again, &theirs, "y");
        });

        let exit = next(&events);
        assert_eq!(exit, Event { generation: 1, what: What::Exited });
        assert_eq!(client.handle(exit), None, "a child runs: the callback's");
        assert_eq!(*answers.borrow(), [("x", Answer::Exited)]);
        assert_eq!(client.generation(), 2);

        assert_eq!(step(&client, &events), None);
        assert_eq!(answers.borrow()[1], said("y", json!("y")));
        assert_eq!(answers.borrow().len(), 2);
    }

    #[test]
    fn a_callback_may_make_a_request_of_its_own() {
        // From the callback of a reply: the second request is sent, and
        // answered in its turn.
        let echo = Fake::new("within-reply", ECHO);
        let (client, events) = client(Stderr::Untouched);
        let client = Rc::new(client);
        let answers = Answers::default();
        client.start(echo.command()).unwrap();
        ask_then(&client, &answers, "a", "b");
        assert_eq!(step(&client, &events), None);
        assert_eq!(step(&client, &events), None);
        assert_eq!(*answers.borrow(), [said("a", json!("a")), said("b", json!("b"))]);

        // From the callback of a request the exit answers: there is no
        // child to send the second to, and it is told so.
        let patient = Fake::new("within-exit", PATIENT);
        let (client, events) = self::client(Stderr::Untouched);
        let client = Rc::new(client);
        let answers = Answers::default();
        client.start(patient.command()).unwrap();
        ask_then(&client, &answers, "c", "d");
        client.close();
        while step(&client, &events) != Some(News::Exited) {}
        assert_eq!(*answers.borrow(), [("c", Answer::Exited), ("d", Answer::NotSent)]);
    }

    #[test]
    fn a_line_that_is_not_utf8_ends_the_reading_and_the_child_is_let_go() {
        // Says its pid, then a line that is no text, and waits on its
        // stdin, where nothing comes.
        let fake = Fake::new(
            "not-utf8",
            r#"
printf '{"event":"pid","payload":%s}\n' "$$"
printf '\377\376 is not UTF-8\n'
while IFS= read -r line; do :; done
"#,
        );
        let (client, events) = client(Stderr::Untouched);
        let answers = Answers::default();
        client.start(fake.command()).unwrap();
        let pid = pid_of(&client, &events);

        // Nothing here closes the client. The child ends because its
        // thread, which can read no further, closes its stdin.
        let exit = next(&events);
        assert_eq!(exit, Event { generation: 1, what: What::Exited });
        assert!(!proc_of(pid).exists(), "and it was waited for");
        ask(&client, &answers, "late");
        assert_eq!(client.handle(exit), Some(News::Exited));
        ask(&client, &answers, "later");
        assert_eq!(*answers.borrow(), [("late", Answer::NotSent), ("later", Answer::NotSent)]);
    }

    #[test]
    fn a_write_that_fails_is_answered_once_and_not_again_at_the_exit() {
        // Closes its stdin, and says its pid once that is done. Then it
        // lives until its stderr ends. That is a pipe it reads here, with
        // the other end in the test's hands: the child goes when the test
        // lets go, which a test that fails does too.
        let fake = Fake::new(
            "write-fails",
            r#"
exec 0<&-
printf '{"event":"pid","payload":%s}\n' "$$"
while IFS= read -r line <&2; do :; done
echo '{"event":"bye","payload":null}'
"#,
        );
        let (theirs, ours) = io::pipe().unwrap();
        let mut command = fake.command();
        command.stderr(theirs);
        let (client, events) = client(Stderr::Untouched);
        let answers = Answers::default();
        client.start(command).unwrap();
        let pid = pid_of(&client, &events);

        // A child that another test starts at that moment has the end that
        // reads too, until it is the program it is to be.
        until("the last reader to go", || {
            lock(&client.stdin.borrow()).as_mut().unwrap().write_all(b"\n").is_err()
        });

        // The child lives and nobody reads the pipe: the write fails, now
        // and the next time.
        ask(&client, &answers, "a");
        assert_eq!(*answers.borrow(), [("a", Answer::NotSent)]);
        ask(&client, &answers, "b");
        assert_eq!(answers.borrow()[1], ("b", Answer::NotSent));
        assert!(proc_of(pid).exists());
        assert_eq!(waiting(&client), 0);

        drop(ours);
        let bye = News::Broadcast { event: "bye".into(), payload: Value::Null };
        assert_eq!(step(&client, &events), Some(bye));
        assert_eq!(step(&client, &events), Some(News::Exited));
        assert_eq!(answers.borrow().len(), 2, "neither was answered again");
    }

    #[test]
    fn stderr_is_handed_over_line_by_line_before_the_exit() {
        // Says why it gives up, then writes a few thousand lines at once
        // and exits with them still in the pipe.
        const NOTES: usize = 5000;
        let fake = Fake::new(
            "stderr",
            r#"
echo 'minka-ledger: cannot open /nowhere/book.db: unable to open database file' >&2
cat notes >&2
exit 1
"#,
        );
        let notes: String = (0..NOTES).map(|n| format!("note {n}\n")).collect();
        std::fs::write(fake.dir.0.join("notes"), notes).unwrap();

        // This sink hands an event over only when the test takes it, so
        // the lines get through one by one, long after the child has
        // ended: an exit told before the last of them would be seen here.
        let (tx, events) = mpsc::sync_channel(0);
        let client = Client::new("minka-ipc-test", Stderr::Lines, move |event| {
            let _ = tx.send(event);
        });
        client.start(fake.command()).unwrap();
        let open = "minka-ledger: cannot open /nowhere/book.db: unable to open database file";
        assert_eq!(step(&client, &events), Some(News::Stderr(open.into())));
        for n in 0..NOTES {
            assert_eq!(step(&client, &events), Some(News::Stderr(format!("note {n}"))));
        }
        assert_eq!(step(&client, &events), Some(News::Exited));
    }

    #[test]
    fn stderr_that_is_untouched_is_the_callers() {
        let fake = Fake::new("stderr-untouched", "echo 'to nobody' >&2\n");
        let (client, events) = client(Stderr::Untouched);
        let mut command = fake.command();
        command.stderr(Stdio::null());
        client.start(command).unwrap();
        assert_eq!(step(&client, &events), Some(News::Exited));
    }

    #[test]
    fn a_child_that_cannot_be_started_is_an_error_and_takes_no_request() {
        let fake = Fake::new("no-start", ECHO);
        let (client, events) = client(Stderr::Untouched);
        let answers = Answers::default();
        assert!(client.start(Command::new(fake.dir.0.join("no-such-program"))).is_err());
        assert_eq!(client.generation(), 1);
        ask(&client, &answers, "nobody");
        assert_eq!(*answers.borrow(), [("nobody", Answer::NotSent)]);

        // One that can be started is the next generation, and works.
        client.start(fake.command()).unwrap();
        ask(&client, &answers, "somebody");
        assert_eq!(
            next(&events),
            Event { generation: 2, what: What::Reply { id: 2, result: Ok(json!("somebody")) } }
        );
    }

    #[test]
    fn a_variable_that_is_set_and_not_empty_names_the_program() {
        let named = program(Some("/opt/try/minka-ledger".into()), "minka-ledger");
        assert_eq!(named.get_program(), "/opt/try/minka-ledger");
    }

    #[test]
    fn otherwise_the_program_is_this_binary_under_the_name() {
        // MinkaDE's one binary picks the app by that name: under the
        // parent's own it would be a second parent. std has no getter for
        // the name, so this reads how it prints a command whose name is not
        // its program.
        for variable in [None, Some(OsString::new())] {
            let own = program(variable, "minka-ledger");
            assert_eq!(own.get_program(), "/proc/self/exe");
            assert_eq!(format!("{own:?}"), r#"["/proc/self/exe"] "minka-ledger""#);
        }
    }
}
