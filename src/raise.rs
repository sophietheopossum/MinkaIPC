//! Bringing an app's own window to the front.
//!
//! A Wayland client cannot activate its own window, so an app whose second
//! launch was turned away (`minka_instance::Event::TurnedAway`) asks the
//! compositor: `workspaces.get` for its window, then `windows.activate` for
//! it. ShojiWM's activate is a dock click: it restores a minimised window
//! and switches to and focuses any other, but a window that is in front
//! already it MINIMISES. In front is the config's rule
//! (`minimize_on_reactivate` in its window_manager.rs): focused, not
//! minimised, on the workspace its monitor shows, and not a tile. Only
//! such a window is left alone.
//!
//! Focused and not minimised is not enough to tell. Switching to a
//! workspace with no window on it focuses nothing else
//! (`focus_active_window` in the config's workspace.rs), so the window left
//! behind still reads `focused`, and a focused tile can be scrolled out of
//! view. An activate switches or pans to either and minimises neither. (The
//! first is read from the config and the core on 4/12/2026, not tried in a
//! session.)
//!
//! [`choose`] is that choice over a `workspaces.get` result, and
//! [`raise_at`] the two requests on a connection of their own. MinkaConf,
//! MinkaSyu and MinkaMon raise their windows with it, each with its own
//! rule for which window is its own; MinkaMon's looks at the whole result
//! ([`raise_chosen_at`]). [`trouble`] is what each says in its log when a
//! raise did not bring its window up.

use std::path::Path;
use std::time::Duration;

use serde_json::{json, Value};

use crate::{Blocking, IpcClient, RequestError};

/// How long one raise may take, both requests together. The compositor
/// answers in a few milliseconds; this is for one that is stalled.
pub const WAIT: Duration = Duration::from_secs(2);

/// What raising an app's window comes to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Raise {
    /// `windows.activate` for the window of this id.
    Activate(String),
    /// A window of the app is in front: focused, not minimised, on the
    /// workspace its monitor shows, and not a tile. Nothing is sent, since
    /// activating it would minimise it.
    InFront,
    /// The session has no window of the app.
    NoWindow,
}

/// Every window of a `workspaces.get` result after the workspace it is on,
/// in the result's order: `monitors[].workspaces[].windows[]`.
fn windows(view: &Value) -> impl Iterator<Item = (&Value, &Value)> {
    fn list<'a>(value: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
        value[key].as_array().into_iter().flatten()
    }
    list(view, "monitors")
        .flat_map(|monitor| list(monitor, "workspaces"))
        .flat_map(|workspace| list(workspace, "windows").map(move |window| (workspace, window)))
}

/// Whether an activate could minimise a focused window on `workspace`: the
/// config does that only on the workspace its monitor shows (`active`) and
/// only to a window that is no tile (`isTiled`). A workspace that says
/// neither counts as shown and not tiled, so that no window is activated
/// into being minimised for want of a flag.
fn shown_and_not_tiled(workspace: &Value) -> bool {
    workspace["active"].as_bool() != Some(false) && workspace["isTiled"].as_bool() != Some(true)
}

/// What to do for the app whose windows `ours` picks out of `view`, the
/// result of `workspaces.get`. `ours` is given each window as the result
/// has it (`id`, `appId`, `title`, `role`, `focused`, `minimized`, ...).
///
/// With several windows of the app, one that is in front (focused, not
/// minimised, on a workspace that is shown and not tiled) makes it
/// [`Raise::InFront`], wherever it is in the result; otherwise the first of
/// them in the result is the one to activate. A window with no id cannot
/// be activated and is passed over.
pub fn choose(view: &Value, ours: impl Fn(&Value) -> bool) -> Raise {
    let mut first = None;
    for (workspace, window) in windows(view).filter(|(_, window)| ours(window)) {
        let Some(id) = window["id"].as_str() else {
            continue;
        };
        let flag = |key: &str| window[key].as_bool().unwrap_or(false);
        if flag("focused") && !flag("minimized") && shown_and_not_tiled(workspace) {
            return Raise::InFront;
        }
        first.get_or_insert(id);
    }
    first.map_or(Raise::NoWindow, |id| Raise::Activate(id.to_owned()))
}

/// Picks the windows whose `appId` is `app_id`, for [`choose`] and
/// [`raise_at`].
pub fn app_id(app_id: &str) -> impl Fn(&Value) -> bool + '_ {
    move |window| window["appId"].as_str() == Some(app_id)
}

/// Asks the compositor on `socket` for its windows and, when [`choose`]
/// says so, to activate the app's: both on one connection of its own and
/// by one deadline, `timeout` from now. The activate's answer is waited
/// for, so the request has been read before the connection closes. It
/// blocks: for a thread that may wait, never a render loop (rule R1).
pub fn raise_at(
    socket: &Path,
    ours: impl Fn(&Value) -> bool,
    timeout: Duration,
) -> Result<Raise, RequestError> {
    raise_chosen_at(socket, |view| choose(view, ours), timeout)
}

/// [`raise_at`] with the choice handed in: `decide` is given the result of
/// `workspaces.get` and says what the raise comes to. For an app whose
/// rule is more than one test of a window: MinkaMon takes the window that
/// has its main role, and the one with its title only when none has the
/// role. [`choose`] is what such a rule is made of.
pub fn raise_chosen_at(
    socket: &Path,
    decide: impl FnOnce(&Value) -> Raise,
    timeout: Duration,
) -> Result<Raise, RequestError> {
    let mut session = Blocking::connect(socket, timeout)?;
    let choice = decide(&session.ask("workspaces.get", json!({}))?);
    if let Raise::Activate(id) = &choice {
        session.ask("windows.activate", json!({ "windowId": id }))?;
    }
    Ok(choice)
}

/// [`raise_at`] on the session's socket ([`IpcClient::socket_path`]).
pub fn raise(ours: impl Fn(&Value) -> bool, timeout: Duration) -> Result<Raise, RequestError> {
    let socket = IpcClient::socket_path().ok_or(RequestError::NoSocket)?;
    raise_at(&socket, ours, timeout)
}

/// What an app that was started again says in its log of a raise that did
/// not bring its window to the front; `None` for one that did, or had no
/// need to. `window` says which window was looked for, after "window of":
/// "app id MinkaConf".
pub fn trouble(raised: &Result<Raise, RequestError>, window: &str) -> Option<String> {
    match raised {
        Ok(Raise::Activate(_) | Raise::InFront) => None,
        Ok(Raise::NoWindow) => Some(format!(
            "started again, and the session has no window of {window} to raise"
        )),
        Err(e) => Some(format!(
            "started again, and this window could not be raised: {e}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake::{cleanup, read_request, server};
    use std::io::{BufReader, Read, Write};
    use std::os::unix::net::UnixStream;
    use std::sync::mpsc;
    use std::time::Instant;

    const APP: &str = "MinkaConf";
    const WAIT: Duration = Duration::from_secs(5);

    /// A window as `workspaces.get` gives it (the config's
    /// `WindowView::to_json`), but for its rect.
    fn window(id: &str, app: &str, focused: bool, minimized: bool) -> Value {
        json!({
            "id": id,
            "appId": app,
            "title": app,
            "focused": focused,
            "maximized": false,
            "minimized": minimized,
            "fullscreen": false,
            "lastFocusedAt": 0,
            "role": null,
        })
    }

    /// A workspace as `workspaces.get` gives it (the config's
    /// `WorkspacesView::to_json`): `active` when its monitor shows it,
    /// `isTiled` when its windows are tiles.
    fn workspace(index: u32, active: bool, tiled: bool, windows: Value) -> Value {
        json!({
            "index": index,
            "windowCount": windows.as_array().map_or(0, Vec::len),
            "isTiled": tiled,
            "active": active,
            "windows": windows,
        })
    }

    /// A result of `workspaces.get` with one monitor, which shows its
    /// workspace of index `shown`.
    fn monitor(shown: u32, workspaces: Value) -> Value {
        json!({
            "currentMonitor": "eDP-1",
            "monitors": [{ "name": "eDP-1", "active": shown, "workspaces": workspaces }],
        })
    }

    /// A result of `workspaces.get` with `windows` on one workspace, which
    /// is shown and not tiled.
    fn view(windows: Value) -> Value {
        monitor(1, json!([workspace(1, true, false, windows)]))
    }

    fn chosen(windows: Value) -> Raise {
        choose(&view(windows), app_id(APP))
    }

    fn activate(id: &str) -> Raise {
        Raise::Activate(id.to_owned())
    }

    #[test]
    fn a_window_that_is_not_focused_is_activated() {
        assert_eq!(
            chosen(json!([window("w7", APP, false, false)])),
            activate("w7")
        );
    }

    #[test]
    fn a_minimised_window_is_activated_focused_or_not() {
        assert_eq!(
            chosen(json!([window("w7", APP, false, true)])),
            activate("w7")
        );
        assert_eq!(
            chosen(json!([window("w7", APP, true, true)])),
            activate("w7")
        );
    }

    #[test]
    fn a_window_that_is_focused_and_not_minimised_is_left_alone() {
        assert_eq!(
            chosen(json!([window("w7", APP, true, false)])),
            Raise::InFront
        );
    }

    #[test]
    fn a_focused_window_on_a_workspace_that_is_not_shown_is_activated() {
        // The monitor shows workspace 2, which has no window, and the focus
        // is still on the window left on workspace 1. An activate there
        // switches to it and minimises nothing.
        let hidden = workspace(1, false, false, json!([window("w7", APP, true, false)]));
        let empty = workspace(2, true, false, json!([]));
        let view = monitor(2, json!([hidden.clone(), empty]));
        assert_eq!(choose(&view, app_id(APP)), activate("w7"));
        // With another window of the app on the workspace that is shown,
        // neither is in front: the first in the result.
        let shown = workspace(2, true, false, json!([window("w8", APP, false, false)]));
        let view = monitor(2, json!([hidden, shown]));
        assert_eq!(choose(&view, app_id(APP)), activate("w7"));
    }

    #[test]
    fn a_focused_tile_is_activated() {
        // The compositor minimises no tile: an activate pans to it.
        let tile = json!([window("w7", APP, true, false)]);
        for shown in [true, false] {
            let view = monitor(1, json!([workspace(1, shown, true, tile.clone())]));
            assert_eq!(choose(&view, app_id(APP)), activate("w7"), "shown: {shown}");
        }
    }

    #[test]
    fn a_workspace_that_does_not_say_counts_as_shown_and_not_tiled() {
        // There an activate could minimise the focused window, so it is
        // left alone: no flag, null, or something that is no flag.
        let focused = json!([window("w7", APP, true, false)]);
        for silent in [
            json!({ "index": 1, "windows": focused }),
            json!({ "index": 1, "active": null, "isTiled": null, "windows": focused }),
            json!({ "index": 1, "active": 0, "isTiled": "yes", "windows": focused }),
        ] {
            let view = monitor(1, json!([silent]));
            assert_eq!(choose(&view, app_id(APP)), Raise::InFront, "{view}");
        }
    }

    #[test]
    fn a_session_without_the_apps_window_has_nothing_to_raise() {
        assert_eq!(chosen(json!([])), Raise::NoWindow);
        assert_eq!(
            choose(&json!({ "monitors": [] }), app_id(APP)),
            Raise::NoWindow
        );
        // A result that is no view at all, and one whose lists are not lists.
        assert_eq!(choose(&Value::Null, app_id(APP)), Raise::NoWindow);
        assert_eq!(
            choose(&json!({ "monitors": { "workspaces": 3 } }), app_id(APP)),
            Raise::NoWindow
        );
        // A window that cannot be named cannot be activated.
        assert_eq!(
            chosen(json!([{ "appId": APP, "focused": false }, { "id": 7, "appId": APP }])),
            Raise::NoWindow
        );
    }

    #[test]
    fn another_apps_window_is_never_the_one() {
        // Not chosen, focused or not, and its focus says nothing of ours.
        assert_eq!(
            chosen(json!([
                window("w1", "firefox", true, false),
                window("w2", "kitty", false, true),
            ])),
            Raise::NoWindow
        );
        assert_eq!(
            chosen(json!([
                window("w1", "firefox", true, false),
                window("w7", APP, false, false),
            ])),
            activate("w7")
        );
        // The app id is compared whole, in its case; one not known yet is
        // null.
        assert_eq!(
            chosen(json!([
                window("w1", "minkaconf", false, false),
                window("w2", "MinkaConf2", false, false),
                { "id": "w3", "appId": null, "focused": false, "minimized": false },
            ])),
            Raise::NoWindow
        );
    }

    #[test]
    fn of_two_windows_of_the_app_one_in_front_is_enough_and_the_first_is_activated_otherwise() {
        // One of them is in front, first or last: nothing to do.
        assert_eq!(
            chosen(json!([
                window("w7", APP, false, false),
                window("w8", APP, true, false),
            ])),
            Raise::InFront
        );
        assert_eq!(
            chosen(json!([
                window("w7", APP, true, false),
                window("w8", APP, false, true),
            ])),
            Raise::InFront
        );
        // Neither is: the first in the result.
        assert_eq!(
            chosen(json!([
                window("w7", APP, false, true),
                window("w8", APP, false, false),
            ])),
            activate("w7")
        );
        assert_eq!(
            chosen(json!([
                window("w8", APP, false, false),
                window("w7", APP, false, false),
            ])),
            activate("w8")
        );
    }

    #[test]
    fn windows_are_found_on_every_monitor_and_workspace() {
        let view = json!({
            "currentMonitor": "eDP-1",
            "monitors": [
                { "name": "eDP-1", "workspaces": [
                    { "index": 1, "windows": [window("w1", "firefox", true, false)] },
                    { "index": 2, "windows": [] },
                ] },
                { "name": "DP-1", "workspaces": [
                    { "index": 1, "windows": [window("w2", "kitty", false, false)] },
                    { "index": 2, "windows": [window("w7", APP, false, false)] },
                ] },
            ],
        });
        assert_eq!(choose(&view, app_id(APP)), activate("w7"));
        // Any rule picks: a title, as MinkaMon knows its main window by.
        assert_eq!(
            choose(&view, |window| window["title"] == "kitty"),
            activate("w2")
        );
    }

    /// Answers `request` with `answer`, which is given the request's id.
    fn reply(stream: &mut UnixStream, request: &Value, mut answer: Value) {
        answer["id"] = request["id"].clone();
        stream.write_all(format!("{answer}\n").as_bytes()).unwrap();
    }

    #[test]
    fn raising_asks_for_the_windows_and_activates_the_apps_on_one_connection() {
        let (tx, rx) = mpsc::channel();
        let (path, server) = server("raise-activate", move |mut stream| {
            let first = read_request(&stream);
            // A broadcast first, as every client is sent them.
            let broadcast = json!({ "event": "workspaces.changed", "payload": {} });
            stream
                .write_all(format!("{broadcast}\n").as_bytes())
                .unwrap();
            let windows = json!([
                window("w1", "firefox", true, false),
                window("w7", APP, false, false),
            ]);
            reply(&mut stream, &first, json!({ "result": view(windows) }));
            let second = read_request(&stream);
            // The first id answered again, which is not the one waited for,
            // then a command's answer, which has no result.
            reply(&mut stream, &first, json!({ "result": "late" }));
            reply(&mut stream, &second, json!({}));
            tx.send((first, second)).unwrap();
        });
        let raised = raise_at(&path, app_id(APP), WAIT);
        server.join().unwrap();
        cleanup(&path);
        assert_eq!(raised.unwrap(), activate("w7"));
        let (first, second) = rx.recv().unwrap();
        assert_eq!(
            first,
            json!({ "id": 1, "method": "workspaces.get", "params": {} })
        );
        assert_eq!(
            second,
            json!({ "id": 2, "method": "windows.activate", "params": { "windowId": "w7" } })
        );
    }

    /// What a server was sent after it answered `workspaces.get` with
    /// `windows`, until the client hung up, and what the raise came to.
    fn after_the_windows(name: &str, windows: Value) -> (Result<Raise, RequestError>, String) {
        let (tx, rx) = mpsc::channel();
        let (path, server) = server(name, move |mut stream| {
            let first = read_request(&stream);
            reply(&mut stream, &first, json!({ "result": view(windows) }));
            let mut rest = String::new();
            let _ = BufReader::new(&stream).read_to_string(&mut rest);
            tx.send(rest).unwrap();
        });
        let raised = raise_at(&path, app_id(APP), WAIT);
        server.join().unwrap();
        cleanup(&path);
        (raised, rx.recv().unwrap())
    }

    #[test]
    fn a_window_in_front_or_not_there_is_asked_about_and_nothing_is_activated() {
        let (raised, rest) =
            after_the_windows("raise-front", json!([window("w7", APP, true, false)]));
        assert_eq!(raised.unwrap(), Raise::InFront);
        assert_eq!(rest, "");
        let (raised, rest) = after_the_windows(
            "raise-absent",
            json!([window("w1", "firefox", false, false)]),
        );
        assert_eq!(raised.unwrap(), Raise::NoWindow);
        assert_eq!(rest, "");
    }

    #[test]
    fn a_raise_can_be_decided_over_the_whole_result() {
        // The rule is given the result as the compositor sent it, and the
        // window it names is the one activated.
        let (tx, rx) = mpsc::channel();
        let (path, server) = server("raise-decided", move |mut stream| {
            let first = read_request(&stream);
            let windows = json!([
                window("w1", "firefox", true, false),
                window("w7", APP, false, false),
            ]);
            reply(&mut stream, &first, json!({ "result": view(windows) }));
            let second = read_request(&stream);
            reply(&mut stream, &second, json!({}));
            tx.send(second).unwrap();
        });
        let seen = std::cell::RefCell::new(Value::Null);
        let raised = raise_chosen_at(
            &path,
            |view| {
                seen.replace(view.clone());
                // Whatever the windows say of themselves.
                activate("w1")
            },
            WAIT,
        );
        server.join().unwrap();
        cleanup(&path);
        assert_eq!(raised.unwrap(), activate("w1"));
        assert_eq!(
            seen.into_inner(),
            view(json!([
                window("w1", "firefox", true, false),
                window("w7", APP, false, false),
            ]))
        );
        assert_eq!(
            rx.recv().unwrap(),
            json!({ "id": 2, "method": "windows.activate", "params": { "windowId": "w1" } })
        );
    }

    #[test]
    fn a_rule_that_decides_on_nothing_sends_nothing() {
        for decided in [Raise::InFront, Raise::NoWindow] {
            let (tx, rx) = mpsc::channel();
            let (path, server) = server("raise-undecided", move |mut stream| {
                let first = read_request(&stream);
                let windows = json!([window("w7", APP, false, false)]);
                reply(&mut stream, &first, json!({ "result": view(windows) }));
                let mut rest = String::new();
                let _ = BufReader::new(&stream).read_to_string(&mut rest);
                tx.send(rest).unwrap();
            });
            let wanted = decided.clone();
            let raised = raise_chosen_at(&path, |_| decided, WAIT);
            server.join().unwrap();
            cleanup(&path);
            assert_eq!(raised.unwrap(), wanted);
            assert_eq!(rx.recv().unwrap(), "");
        }
    }

    #[test]
    fn a_raise_that_did_not_bring_the_window_up_says_why() {
        let window = "app id MinkaConf";
        assert_eq!(trouble(&Ok(activate("w7")), window), None);
        assert_eq!(trouble(&Ok(Raise::InFront), window), None);
        assert_eq!(
            trouble(&Ok(Raise::NoWindow), window).as_deref(),
            Some("started again, and the session has no window of app id MinkaConf to raise")
        );
        assert_eq!(
            trouble(&Err(RequestError::TimedOut), window).as_deref(),
            Some("started again, and this window could not be raised: no answer in time")
        );
        assert_eq!(
            trouble(&Err(RequestError::NoSocket), "role minkamon.main").as_deref(),
            Some(
                "started again, and this window could not be raised: \
                 XDG_RUNTIME_DIR / WAYLAND_DISPLAY not set"
            )
        );
    }

    #[test]
    fn a_compositor_that_refuses_or_is_not_there_is_an_error() {
        let (path, server) = server("raise-refused", |mut stream| {
            let first = read_request(&stream);
            reply(
                &mut stream,
                &first,
                json!({ "error": "unknown method: workspaces.get" }),
            );
        });
        let raised = raise_at(&path, app_id(APP), WAIT);
        server.join().unwrap();
        cleanup(&path);
        assert!(
            matches!(&raised, Err(RequestError::Server(e)) if e == "unknown method: workspaces.get"),
            "{raised:?}"
        );
        // Nothing listens there any more.
        let raised = raise_at(&path, app_id(APP), WAIT);
        assert!(matches!(raised, Err(RequestError::Io(_))), "{raised:?}");
    }

    #[test]
    fn an_activate_that_is_not_answered_times_out_by_the_one_deadline() {
        let (done, wait) = mpsc::channel::<()>();
        let (path, server) = server("raise-silent", move |mut stream| {
            let first = read_request(&stream);
            let windows = json!([window("w7", APP, false, false)]);
            reply(&mut stream, &first, json!({ "result": view(windows) }));
            // The activate is read and never answered, until the test is done.
            assert_eq!(read_request(&stream)["method"], "windows.activate");
            let _ = wait.recv();
        });
        let start = Instant::now();
        let raised = raise_at(&path, app_id(APP), Duration::from_millis(300));
        let took = start.elapsed();
        done.send(()).unwrap();
        server.join().unwrap();
        cleanup(&path);
        assert!(matches!(raised, Err(RequestError::TimedOut)), "{raised:?}");
        assert!(took < Duration::from_secs(2), "{took:?}");
    }
}
