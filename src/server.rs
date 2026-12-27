//! The other end of [`child`](crate::child): an app's core, which answers
//! requests on its stdio until its stdin ends. The wire format is the
//! session socket's (see the top of the crate). MinkaSyu's core and
//! MinkaLedger's are this loop around methods of their own.
//!
//! What is here is what a line means: a line that is not JSON is ignored,
//! as the socket ignores one, a message with no id is acted on and not
//! answered, and each line that goes out is written whole. Which thread
//! answers a method, what a refusal is and a handler that panics are the
//! core's.
//!
//! MinkaThermal's service is not on this. It answers a line that cannot be
//! read, holds every client's params to an object, and writes to sockets
//! that must never make it wait.

use std::io::{BufRead, Write};

use serde_json::{Value, json};

/// One line of a core's stdin.
#[derive(Debug, Clone, PartialEq)]
pub struct Request {
    /// What its reply carries. None: it asks for none.
    pub id: Option<Value>,
    /// Empty when the message names none, which no core has a method for.
    pub method: String,
    /// Null when the message has none.
    pub params: Value,
}

impl Request {
    /// None for a line that is not JSON.
    pub fn read(line: &str) -> Option<Request> {
        let mut message: Value = serde_json::from_str(line).ok()?;
        Some(Request {
            id: message.get("id").cloned(),
            method: message.get("method").and_then(Value::as_str).unwrap_or_default().to_owned(),
            params: message.get_mut("params").map(Value::take).unwrap_or_default(),
        })
    }
}

/// Hands each request on stdin to `answer`, one after the other, until the
/// other end closes it.
pub fn requests(answer: impl FnMut(Request)) {
    requests_in(std::io::stdin().lock(), answer);
}

fn requests_in(input: impl BufRead, answer: impl FnMut(Request)) {
    input
        .lines()
        .map_while(Result::ok)
        .filter_map(|line| Request::read(&line))
        .for_each(answer);
}

/// The line that answers the request with this id, an error as its code and
/// its message. None for a request that asks for no reply.
pub fn reply(id: Option<Value>, result: Result<Value, (&str, String)>) -> Option<String> {
    let id = id?;
    let reply = match result {
        Ok(result) => json!({ "id": id, "result": result }),
        Err((code, message)) => {
            json!({ "id": id, "error": { "code": code, "message": message } })
        }
    };
    Some(reply.to_string())
}

/// The line that tells whoever listens of `event`.
pub fn event(event: &str, payload: Value) -> String {
    json!({ "event": event, "payload": payload }).to_string()
}

/// Writes a line to stdout and flushes it. Stdout is locked for all of it,
/// so lines from two threads never mix. With nobody left to read it the
/// line is dropped: stdin ends as well then, and with it the core.
pub fn say(line: &str) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_is_a_request_whatever_it_leaves_out() {
        let read = Request::read(r#"{"id":7,"method":"check","params":{"all":true}}"#).unwrap();
        assert_eq!(
            read,
            Request {
                id: Some(json!(7)),
                method: "check".into(),
                params: json!({ "all": true }),
            }
        );
        let bare = Request {
            id: None,
            method: "check".into(),
            params: Value::Null,
        };
        assert_eq!(Request::read(r#"{"method":"check"}"#), Some(bare));
        // JSON with no method in it, and a line that is not JSON.
        for line in [r#"{"id":1}"#, r#"{"id":1,"method":5}"#, "[]", "5"] {
            assert_eq!(Request::read(line).map(|r| r.method), Some(String::new()), "{line}");
        }
        assert_eq!(Request::read("check"), None);
    }

    #[test]
    fn requests_are_handed_on_in_order_and_other_lines_passed_over() {
        let input = "{\"method\":\"a\"}\n\n  \nnot json\n {\"method\":\"b\"} \n{\"method\":\"c\"}";
        let mut heard = Vec::new();
        requests_in(input.as_bytes(), |r| heard.push(r.method));
        assert_eq!(heard, ["a", "b", "c"]);
    }

    #[test]
    fn a_reply_carries_the_id_and_the_result_or_the_error() {
        let parsed = |line: Option<String>| -> Value {
            serde_json::from_str(&line.expect("a request with an id is answered")).unwrap()
        };
        assert_eq!(
            parsed(reply(Some(json!(7)), Ok(json!([1])))),
            json!({ "id": 7, "result": [1] })
        );
        assert_eq!(
            parsed(reply(Some(json!("x")), Err(("internal", "why".into())))),
            json!({ "id": "x", "error": { "code": "internal", "message": "why" } })
        );
        assert_eq!(reply(None, Ok(Value::Null)), None);
        let line = Some(event("state", json!({ "n": 1 })));
        assert_eq!(parsed(line), json!({ "event": "state", "payload": { "n": 1 } }));
    }
}
