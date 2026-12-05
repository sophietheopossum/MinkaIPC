//! Non-blocking NDJSON client for the ShojiWM IPC socket.
//!
//! Wire format 
//! (see `ShojiWM/packages/config/src/minka/workspace-ipc.ts` in
//! the live config; `~/.config/shojiwm` is a stale installed
//! copy the session overrides via `SHOJI_CONFIG`):
//!   request    {"id": n, "method": "...", "params": {...}}
//!   response   {"id": n, "result": ...} | {"id": n, "error": ...}
//!   broadcast  {"event": "...", "payload": ...}
//!
//! Design rule R1 of the Minka shell: never block the render loop. All
//! socket I/O lives on a dedicated thread, which hands each event, as its
//! line arrives, to the sink the client was started with
//! ([`IpcClient::spawn_to`]): a closure that passes it on to where it is
//! handled. The apps' sinks send into their toolkit's channel to the UI
//! thread, so an event is handled before the next frame and nothing polls
//! for it; this crate never names a toolkit. [`IpcClient::spawn`] and
//! [`IpcClient::spawn_at`] are the same with a sink that sends into a
//! `calloop` channel, for a consumer with an event loop or a thread of its
//! own. The socket is recreated whenever the ShojiWM config hot-reloads, so
//! reconnecting forever (1s backoff) is a feature, not error handling.
//!
//! Two things here block instead, for a caller with no render loop to keep
//! free: [`request_blocking`], one request and its result, and [`raise`],
//! which brings an app's own window to the front.
//!
//! [`child`] is the same wire format over the stdio of a child process, an
//! app's own core, under the same rule: a thread reads, and hands what it
//! reads to a sink.

use std::io::{
    BufRead,
    BufReader,
    Read,
    Write,
};
use std::ops::ControlFlow;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::atomic::{
    AtomicU64,
    Ordering,
};
use std::sync::{
    Arc,
    Mutex,
};
use std::thread;
use std::time::{
    Duration,
    Instant,
};

use calloop::channel::{
    self,
    Channel,
};
use serde_json::{
    json,
    Value,
};

pub mod child;
#[cfg(any(test, feature = "fake"))]
pub mod fake;
pub mod raise;

#[derive(Debug)]
pub enum IpcEvent {
    /// Socket (re)connected. Re-request any state you cache.
    Connected,
    /// Socket lost; the client is already retrying in the background.
    Disconnected,
    /// Server-initiated broadcast, e.g. `snap.preview`.
    Broadcast {
        event: String,
        payload: Value,
    },
    /// Reply to a `request()`, correlated by the returned id.
    Response {
        id: u64,
        result: Result<Value, Value>,
    },
}

impl IpcEvent {
    /// Whether a consumer that handles the broadcasts named in `broadcasts`,
    /// and no other, has a use for this event: every event that is not a
    /// broadcast, and those broadcasts. The compositor sends every client
    /// every broadcast, so a sink asks this before it wakes its consumer
    /// ([`IpcClient::spawn_to`]).
    pub fn is_for(&self, broadcasts: &[&str]) -> bool {
        match self {
            IpcEvent::Broadcast { event, .. } => broadcasts.contains(&event.as_str()),
            _ => true,
        }
    }
}

pub struct IpcClient {
    writer: Arc<Mutex<Option<UnixStream>>>,
    next_id: AtomicU64,
}

impl IpcClient {
    /// `$XDG_RUNTIME_DIR/shojiwm-$WAYLAND_DISPLAY.sock`
    pub fn socket_path() -> Option<PathBuf> {
        let runtime = std::env::var_os(
            "XDG_RUNTIME_DIR",
        )?;
        let display = std::env::var(
            "WAYLAND_DISPLAY",
        ).ok()?;
        Some(
            PathBuf::from(
                runtime
            ).join(
                format!(
                    "shojiwm-{display}.sock"
                )
            )
        )
    }

    /// Start the I/O thread. Insert the returned channel into a calloop
    /// event loop; the thread exits on its own once the channel is dropped.
    pub fn spawn() -> std::io::Result<(Arc<IpcClient>, Channel<IpcEvent>)> {
        let path = Self::socket_path()
            .ok_or_else(|| {
                std::io::Error::other(
                    "XDG_RUNTIME_DIR / WAYLAND_DISPLAY not set",
                )
            })?;
        Self::spawn_at(path)
    }

    /// The same on the socket at `path`: for a caller that is handed its
    /// socket, and for a test with a server of its own. It is
    /// [`IpcClient::spawn_to`] with a sink that sends into the channel, and
    /// says that its consumer is gone once the channel has been dropped.
    pub fn spawn_at(path: PathBuf) -> std::io::Result<(Arc<IpcClient>, Channel<IpcEvent>)> {
        let (tx, rx) = channel::channel();
        let client = Self::spawn_to(path, move |event| match tx.send(event) {
            Ok(()) => ControlFlow::Continue(()),
            Err(_) => ControlFlow::Break(()),
        })?;
        Ok((client, rx))
    }

    /// Start the I/O thread on the socket at `path` and hand every event to
    /// `sink`: [`IpcEvent::Connected`] when the socket is connected, each
    /// broadcast and each reply in the order their lines came, and
    /// [`IpcEvent::Disconnected`] when the connection is lost, after which
    /// the thread connects again. This is the one way events are delivered:
    /// [`IpcClient::spawn_at`] is this with a sink of its own.
    ///
    /// `sink` runs on the I/O thread, so it does no more than hand the event
    /// on to where it is handled (a channel, the wake-up of a UI thread).
    /// What it does not hand on costs its consumer nothing: see
    /// [`IpcEvent::is_for`]. It returns [`ControlFlow::Break`] to say that
    /// its consumer is gone, and the thread ends there, the sink dropped
    /// with it. While it returns [`ControlFlow::Continue`] the thread goes
    /// on, for as long as the process runs.
    pub fn spawn_to(
        path: PathBuf,
        mut sink: impl FnMut(IpcEvent) -> ControlFlow<()> + Send + 'static,
    ) -> std::io::Result<Arc<IpcClient>> {
        let client = Arc::new(IpcClient {
            writer: Arc::new(
                Mutex::new(
                    None,
                ),
            ),
            next_id: AtomicU64::new(1),
        });

        let writer = Arc::clone(&client.writer);
        thread::Builder::new()
            .name("minka-ipc".into())
            .spawn(move || loop {
                let stream = match UnixStream::connect(&path) {
                    Ok(s) => s,
                    Err(_) => {
                        thread::sleep(Duration::from_secs(1));
                        continue;
                    }
                };
                *writer
                    .lock()
                    .unwrap() = stream
                    .try_clone()
                    .ok();
                if sink(IpcEvent::Connected).is_break() {
                    // consumer gone
                    return;
                }

                let reader = BufReader::new(
                    &stream,
                );
                for line in reader.lines() {
                    let Ok(
                        line
                    ) = line else {
                        break
                    };
                    let Some(
                        event
                    ) = parse_line(
                        &line
                    ) else {
                        continue;
                    };
                    if sink(event).is_break() {
                        return;
                    }
                }

                *writer
                    .lock()
                    .unwrap() = None;
                if sink(IpcEvent::Disconnected).is_break() {
                    return;
                }
                thread::sleep(
                    Duration::from_secs(1)
                );
            })?;

        Ok(client)
    }

    /// Fire a request; the reply arrives as `IpcEvent::Response` with the
    /// returned id. Returns None when currently disconnected (drop-and-move-
    /// on is correct here: on `Connected` callers re-request fresh state).
    pub fn request(
        &self, method: &str, params: Value
    ) -> Option<u64> {
        let id = self.next_id.
            fetch_add(
                1,
                Ordering::Relaxed,
            );
        let line = json!({ "id": id, "method": method, "params": params });
        let mut guard = self.writer
            .lock()
            .unwrap();
        let stream = guard
            .as_mut()?;
        let mut payload = line
            .to_string();
        payload
            .push(
                '\n',
            );
        match stream.write_all(
            payload
                .as_bytes(),
        ) {
            Ok(()) => Some(id),
            Err(_) => {
                // reader thread will notice and reconnect
                *guard = None;
                None
            }
        }
    }
}

/// Why [`request_blocking`] got no result.
#[derive(Debug)]
pub enum RequestError {
    /// `XDG_RUNTIME_DIR` or `WAYLAND_DISPLAY` is not set.
    NoSocket,
    /// Connecting, sending or reading failed, or the server hung up
    /// before it answered.
    Io(std::io::Error),
    /// No answer within the timeout.
    TimedOut,
    /// The server answered with an error.
    Server(Value),
}

impl std::fmt::Display for RequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RequestError::NoSocket => f.write_str("XDG_RUNTIME_DIR / WAYLAND_DISPLAY not set"),
            RequestError::Io(e) => write!(f, "{e}"),
            RequestError::TimedOut => f.write_str("no answer in time"),
            RequestError::Server(e) => write!(f, "the compositor answered with an error: {e}"),
        }
    }
}

impl std::error::Error for RequestError {}

/// One request and its result, on a connection of its own, for a caller
/// with no event loop to put [`IpcClient`]'s channel in (a command line).
/// Once connected it waits for at most `timeout`, however the answer
/// trickles in; broadcasts that arrive meanwhile are skipped. Connecting
/// itself has no bound, as the server accepts on a thread of its own.
/// Not for a render loop (rule R1).
pub fn request_blocking(
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Value, RequestError> {
    let path = IpcClient::socket_path().ok_or(RequestError::NoSocket)?;
    request_blocking_at(&path, method, params, timeout)
}

fn request_blocking_at(
    path: &std::path::Path,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Value, RequestError> {
    Blocking::connect(path, timeout)?.ask(method, params)
}

/// A connection of its own for a caller with no event loop: one request
/// after another, each waited for, and all of them by the one deadline.
/// [`request_blocking`] asks one, and [`raise::raise_at`] two.
struct Blocking {
    stream: UnixStream,
    /// What was read and is not yet taken for a line.
    pending: Vec<u8>,
    deadline: Instant,
    /// The id of the last request sent; the first is 1.
    id: u64,
}

impl Blocking {
    /// The timeout starts here, before connecting.
    fn connect(path: &std::path::Path, timeout: Duration) -> Result<Self, RequestError> {
        let deadline = Instant::now() + timeout;
        let stream = UnixStream::connect(path).map_err(RequestError::Io)?;
        Ok(Blocking {
            stream,
            pending: Vec::new(),
            deadline,
            id: 0,
        })
    }

    /// What is left of the timeout; never zero, which would mean none.
    fn left(&self) -> Result<Duration, RequestError> {
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero())
            .ok_or(RequestError::TimedOut)
    }

    /// Sends one request and waits for its answer. Broadcasts that arrive
    /// meanwhile are skipped, and so is an answer to any other id.
    fn ask(&mut self, method: &str, params: Value) -> Result<Value, RequestError> {
        let failed = |e: std::io::Error| match e.kind() {
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => RequestError::TimedOut,
            _ => RequestError::Io(e),
        };
        self.id += 1;
        self.stream
            .set_write_timeout(Some(self.left()?))
            .map_err(RequestError::Io)?;
        let mut line = json!({ "id": self.id, "method": method, "params": params }).to_string();
        line.push('\n');
        self.stream.write_all(line.as_bytes()).map_err(failed)?;
        // Read by hand, not with read_line: that reads on until a newline, so
        // a peer sending a byte now and then would hold it past the deadline.
        // Here the deadline is looked at before every read.
        let mut chunk = [0u8; 8192];
        loop {
            while let Some(end) = self.pending.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.pending.drain(..=end).collect();
                match std::str::from_utf8(&line).ok().and_then(parse_line) {
                    Some(IpcEvent::Response { id, result }) if id == self.id => {
                        return result.map_err(RequestError::Server);
                    }
                    _ => {}
                }
            }
            self.stream
                .set_read_timeout(Some(self.left()?))
                .map_err(RequestError::Io)?;
            match self.stream.read(&mut chunk) {
                Ok(0) => {
                    return Err(RequestError::Io(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "the compositor hung up before it answered",
                    )));
                }
                Ok(n) => self.pending.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(failed(e)),
            }
        }
    }
}

fn parse_line(
    line: &str
) -> Option<IpcEvent> {
    let value: Value = serde_json::from_str(
        line
    )
        .ok()?;
    if let Some(
        event
    ) = value.get("event").and_then(Value::as_str) {
        return Some(IpcEvent::Broadcast {
            event: event
                .to_string(),
            payload: value
                .get(
                    "payload"
                ).cloned()
                .unwrap_or(
                    Value::Null
                ),
        });
    }
    let id = value
        .get("id").and_then(Value::as_u64)?;
    let result = match value.get("error") {
        Some(err) => Err(
            err
                .clone(),
        ),
        None => Ok(
            value
                .get(
                    "result"
                ).cloned()
                .unwrap_or(
                    Value::Null
                )
        ),
    };
    Some(
        IpcEvent::Response {
            id,
            result,
        }
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake::{cleanup, read_request, server, until, Fake};
    use std::sync::mpsc::{self, Receiver, RecvTimeoutError};

    #[test]
    fn the_answer_is_found_after_broadcasts() {
        let (path, server) = server("answer", |mut stream| {
            let request = read_request(&stream);
            assert_eq!(request["method"], "workspaces.get");
            assert_eq!(request["params"], json!({}));
            let id = &request["id"];
            let reply = format!(
                "{}\n{}\n",
                json!({ "event": "snap.preview", "payload": null }),
                json!({ "id": id, "result": { "currentMonitor": "DP-1" } }),
            );
            stream.write_all(reply.as_bytes()).unwrap();
        });
        let result =
            request_blocking_at(&path, "workspaces.get", json!({}), Duration::from_secs(5));
        server.join().unwrap();
        cleanup(&path);
        assert_eq!(result.unwrap()["currentMonitor"], "DP-1");
    }

    #[test]
    fn an_error_answer_is_an_error() {
        let (path, server) = server("error", |mut stream| {
            let id = read_request(&stream)["id"].clone();
            let reply = format!("{}\n", json!({ "id": id, "error": "no such method" }));
            stream.write_all(reply.as_bytes()).unwrap();
        });
        let result = request_blocking_at(&path, "nope", Value::Null, Duration::from_secs(5));
        server.join().unwrap();
        cleanup(&path);
        assert!(matches!(result, Err(RequestError::Server(e)) if e == "no such method"));
    }

    #[test]
    fn silence_times_out() {
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let (path, server) = server("silence", move |stream| {
            // Holds the connection open, answering nothing, until the test is done.
            let _ = rx.recv();
            drop(stream);
        });
        let start = Instant::now();
        let result =
            request_blocking_at(&path, "workspaces.get", json!({}), Duration::from_millis(200));
        let took = start.elapsed();
        tx.send(()).unwrap();
        server.join().unwrap();
        cleanup(&path);
        assert!(matches!(result, Err(RequestError::TimedOut)), "{result:?}");
        assert!(took < Duration::from_secs(2), "{took:?}");
    }

    #[test]
    fn a_line_that_trickles_in_times_out() {
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let (path, server) = server("trickle", move |mut stream| {
            read_request(&stream);
            // A byte every 20 ms and never a newline, until the test is done.
            stream.write_all(b"{\"id\":1,").unwrap();
            while rx.try_recv().is_err() {
                if stream.write_all(b" ").is_err() {
                    break;
                }
                thread::sleep(Duration::from_millis(20));
            }
        });
        let start = Instant::now();
        let result =
            request_blocking_at(&path, "workspaces.get", json!({}), Duration::from_millis(200));
        let took = start.elapsed();
        tx.send(()).unwrap();
        server.join().unwrap();
        cleanup(&path);
        assert!(matches!(result, Err(RequestError::TimedOut)), "{result:?}");
        assert!(took < Duration::from_secs(1), "{took:?}");
    }

    #[test]
    fn an_answer_in_pieces_is_put_together() {
        let (path, server) = server("pieces", |mut stream| {
            let id = read_request(&stream)["id"].clone();
            let reply = format!("{}\n", json!({ "id": id, "result": { "currentMonitor": "eDP-1" } }));
            let (a, b) = reply.as_bytes().split_at(reply.len() / 2);
            stream.write_all(a).unwrap();
            thread::sleep(Duration::from_millis(30));
            stream.write_all(b).unwrap();
        });
        let result =
            request_blocking_at(&path, "workspaces.get", json!({}), Duration::from_secs(5));
        server.join().unwrap();
        cleanup(&path);
        assert_eq!(result.unwrap()["currentMonitor"], "eDP-1");
    }

    #[test]
    fn hanging_up_is_an_error() {
        let (path, server) = server("hangup", |stream| {
            read_request(&stream);
            drop(stream);
        });
        let result = request_blocking_at(&path, "workspaces.get", json!({}), Duration::from_secs(5));
        server.join().unwrap();
        cleanup(&path);
        assert!(matches!(result, Err(RequestError::Io(_))), "{result:?}");
    }

    #[test]
    fn a_second_request_is_held_to_the_deadline_of_the_first() {
        let (tx, rx) = std::sync::mpsc::channel();
        let (path, server) = server("deadline", move |mut stream| {
            let id = read_request(&stream)["id"].clone();
            let reply = format!("{}\n", json!({ "id": id, "result": "first" }));
            stream.write_all(reply.as_bytes()).unwrap();
            // Whatever else the client sends, until it hangs up.
            let mut rest = String::new();
            let _ = BufReader::new(&stream).read_to_string(&mut rest);
            tx.send(rest).unwrap();
        });
        let mut session = Blocking::connect(&path, Duration::from_secs(5)).unwrap();
        let deadline = session.deadline;
        let first = session.ask("workspaces.get", json!({}));
        assert_eq!(first.unwrap(), "first");
        // An answer gives the next request no time of its own.
        assert_eq!(session.deadline, deadline);
        // The time is up between the two: the second is not even sent.
        session.deadline = Instant::now();
        let second = session.ask("windows.activate", json!({ "windowId": "w7" }));
        assert!(matches!(second, Err(RequestError::TimedOut)), "{second:?}");
        drop(session);
        server.join().unwrap();
        cleanup(&path);
        assert_eq!(rx.recv().unwrap(), "");
    }

    #[test]
    fn no_socket_is_an_error() {
        let path = std::env::temp_dir().join(format!("minka-ipc-test-{}-none.sock", std::process::id()));
        let result = request_blocking_at(&path, "workspaces.get", json!({}), Duration::from_secs(1));
        assert!(matches!(result, Err(RequestError::Io(_))), "{result:?}");
    }

    /// The next event of a spawned client; a panic if none comes in five seconds.
    fn next(events: &Channel<IpcEvent>) -> IpcEvent {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match events.try_recv() {
                Ok(event) => return event,
                Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(2)),
                Err(e) => panic!("no event in five seconds: {e}"),
            }
        }
    }

    #[test]
    fn a_client_spawned_at_a_path_talks_to_the_socket_there() {
        let (path, server) = server("spawn-at", |mut stream| {
            let request = read_request(&stream);
            assert_eq!(request["method"], "minka.revision");
            assert_eq!(request["params"], Value::Null);
            let id = &request["id"];
            let reply = format!("{}\n", json!({ "id": id, "result": { "revision": 5 } }));
            stream.write_all(reply.as_bytes()).unwrap();
            // Returning hangs up.
        });
        let (client, events) = IpcClient::spawn_at(path.clone()).unwrap();
        assert!(matches!(next(&events), IpcEvent::Connected));
        let id = client.request("minka.revision", Value::Null).expect("connected");
        match next(&events) {
            IpcEvent::Response { id: answered, result } => {
                assert_eq!(answered, id);
                assert_eq!(result.unwrap()["revision"], 5);
            }
            other => panic!("{other:?}"),
        }
        server.join().unwrap();
        assert!(matches!(next(&events), IpcEvent::Disconnected));
        // Not connected any more, so nothing is sent and there is no id.
        assert_eq!(client.request("minka.revision", Value::Null), None);
        cleanup(&path);
    }

    /// A client on `fake`'s socket whose sink keeps every event for the
    /// test, and says that its consumer is gone once the test has dropped
    /// its end.
    fn listening(fake: &Fake) -> (Arc<IpcClient>, Receiver<IpcEvent>) {
        let (tx, rx) = mpsc::channel();
        let client = IpcClient::spawn_to(fake.socket.clone(), move |event| match tx.send(event) {
            Ok(()) => ControlFlow::Continue(()),
            Err(_) => ControlFlow::Break(()),
        })
        .unwrap();
        (client, rx)
    }

    /// The next event the sink was given; a panic if none comes in five seconds.
    fn heard(events: &Receiver<IpcEvent>) -> IpcEvent {
        events
            .recv_timeout(Duration::from_secs(5))
            .expect("an event in five seconds")
    }

    /// The name of the broadcast `event` is.
    fn broadcast(event: IpcEvent) -> String {
        match event {
            IpcEvent::Broadcast { event, .. } => event,
            other => panic!("{other:?}"),
        }
    }

    fn line(event: &str) -> Value {
        json!({ "event": event, "payload": { "of": event } })
    }

    #[test]
    fn the_sink_is_given_every_event_in_the_order_it_came() {
        let fake = Fake::new("sink-order", |request| {
            (request["method"] == "workspaces.get").then(|| json!({ "result": { "monitors": [] } }))
        });
        let (client, events) = listening(&fake);
        assert!(matches!(heard(&events), IpcEvent::Connected));

        // A broadcast, then a reply: the request is sent only once the
        // broadcast has been heard, so its reply is written after it.
        fake.broadcast("snap.preview", json!({ "of": "snap.preview" }));
        match heard(&events) {
            IpcEvent::Broadcast { event, payload } => {
                assert_eq!(event, "snap.preview");
                assert_eq!(payload, json!({ "of": "snap.preview" }));
            }
            other => panic!("{other:?}"),
        }
        let id = client
            .request("workspaces.get", json!({}))
            .expect("connected");
        match heard(&events) {
            IpcEvent::Response {
                id: answered,
                result,
            } => {
                assert_eq!(answered, id);
                assert_eq!(result.unwrap(), json!({ "monitors": [] }));
            }
            other => panic!("{other:?}"),
        }

        // Seven lines in one write: the five that are events reach the sink
        // one by one in that order. A line that is no event (not JSON,
        // empty) is passed over, and an error for an answer is an answer.
        fake.say(format!(
            "{}\nnot json\n{}\n\n{}\n{}\n{}",
            line("workspaces.changed"),
            line("windows.rects"),
            json!({ "id": 99, "error": "no such method" }),
            line("ui.startMenu"),
            json!({ "event": "bare" }),
        ));
        assert_eq!(broadcast(heard(&events)), "workspaces.changed");
        assert_eq!(broadcast(heard(&events)), "windows.rects");
        match heard(&events) {
            IpcEvent::Response { id: 99, result } => {
                assert_eq!(result.unwrap_err(), "no such method")
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(broadcast(heard(&events)), "ui.startMenu");
        match heard(&events) {
            IpcEvent::Broadcast { event, payload } => {
                assert_eq!(event, "bare");
                assert_eq!(payload, Value::Null);
            }
            other => panic!("{other:?}"),
        }
        assert!(events.try_recv().is_err(), "nothing else came");
    }

    #[test]
    fn a_session_that_goes_and_comes_back_is_told_to_the_sink() {
        let fake = Fake::new("sink-reconnect", |_| None);
        let (client, events) = listening(&fake);
        assert!(matches!(heard(&events), IpcEvent::Connected));
        let first = client
            .request("workspaces.get", json!({}))
            .expect("connected");
        assert_eq!(fake.wait_for(1)[0].0, 1, "on the first connection");

        // The session goes, and stays away until this test has looked.
        fake.leave();
        assert!(matches!(heard(&events), IpcEvent::Disconnected));
        // The sink is told once the writer is gone, so from then on nothing
        // is sent and there is no id.
        assert_eq!(client.request("workspaces.get", json!({})), None);

        // A session is there again: the thread finds it within a second
        // and says so, and a request goes down the new connection under an
        // id that was not used.
        fake.come_back();
        assert!(matches!(heard(&events), IpcEvent::Connected));
        let second = client
            .request("workspaces.get", json!({}))
            .expect("connected again");
        assert!(second > first);
        let received = fake.wait_for(2);
        assert_eq!(received[1].0, 2, "on the second connection");
        assert_eq!(
            received.len(),
            2,
            "what was asked while away was not sent later"
        );
        assert!(events.try_recv().is_err(), "nothing else came");
    }

    #[test]
    fn the_thread_ends_when_the_sink_says_its_consumer_is_gone() {
        let fake = Fake::new("sink-gone", |_| None);
        let (tx, events) = mpsc::channel();
        let client = IpcClient::spawn_to(fake.socket.clone(), move |event| {
            let last = matches!(&event, IpcEvent::Broadcast { event, .. } if event == "last");
            tx.send(event).unwrap();
            if last {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .unwrap();
        assert!(matches!(heard(&events), IpcEvent::Connected));

        // Three lines in one write. The sink says "gone" at the second.
        fake.say(format!(
            "{}\n{}\n{}",
            line("first"),
            line("last"),
            line("after")
        ));
        assert_eq!(broadcast(heard(&events)), "first");
        assert_eq!(broadcast(heard(&events)), "last");
        // The thread ended there. It dropped the sink, and the sender with
        // it, so the channel says that nobody sends any more: the line that
        // came after "last" was never handed over, and no "disconnected".
        assert!(matches!(
            events.recv_timeout(Duration::from_secs(5)),
            Err(RecvTimeoutError::Disconnected)
        ));
        // It let go of the client as well.
        until("the thread to let go of the client", || {
            Arc::strong_count(&client.writer) == 1
        });
    }

    #[test]
    fn a_client_whose_channel_was_dropped_ends_its_thread_at_the_next_event() {
        let fake = Fake::new("channel-gone", |_| None);
        let (client, events) = IpcClient::spawn_at(fake.socket.clone()).unwrap();
        assert!(matches!(next(&events), IpcEvent::Connected));
        // The thread holds the client's writer for as long as it runs.
        assert_eq!(Arc::strong_count(&client.writer), 2);
        drop(events);
        fake.broadcast("snap.preview", Value::Null);
        until("the thread to end", || {
            Arc::strong_count(&client.writer) == 1
        });
    }

    #[test]
    fn an_event_is_for_a_consumer_unless_it_is_a_broadcast_it_does_not_handle() {
        let broadcast = |event: &str| IpcEvent::Broadcast {
            event: event.into(),
            payload: Value::Null,
        };
        let handled = ["workspaces.changed", "ui.startMenu"];
        assert!(broadcast("workspaces.changed").is_for(&handled));
        assert!(broadcast("ui.startMenu").is_for(&handled));
        assert!(!broadcast("windows.rects").is_for(&handled));
        assert!(!broadcast("snap.preview").is_for(&handled));
        // A name is matched whole.
        assert!(!broadcast("workspaces").is_for(&handled));
        assert!(!broadcast("workspaces.changed.more").is_for(&handled));
        assert!(!broadcast("").is_for(&handled));
        // A consumer that handles no broadcast is given none.
        assert!(!broadcast("workspaces.changed").is_for(&[]));
        // Everything else is for every consumer.
        for broadcasts in [&handled[..], &[]] {
            assert!(IpcEvent::Connected.is_for(broadcasts));
            assert!(IpcEvent::Disconnected.is_for(broadcasts));
            let answer = IpcEvent::Response {
                id: 1,
                result: Ok(Value::Null),
            };
            assert!(answer.is_for(broadcasts));
            let refusal = IpcEvent::Response {
                id: 2,
                result: Err(json!("no")),
            };
            assert!(refusal.is_for(broadcasts));
        }
    }
}
