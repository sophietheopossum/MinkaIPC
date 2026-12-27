# MinkaIPC

Scoped notes for `MinkaIPC/`. The root `AGENTS.md` applies here as well, and says how these files
are organised.

Non-blocking NDJSON client crate for the ShojiWM IPC socket, and (`child`) for a child
process's stdio.

- **An app's own core is a child process spoken to with `minka_ipc::child::Client`**
  (`MinkaIPC/src/child.rs`, 5/12/2026; no toolkit). The app builds the `Command` (`/proc/self/exe`
  under the core's name). A thread reads the child's stdout and hands each reply, each broadcast
  and at the end the exit to a sink the app gives, so nothing polls. A request gets an id and a
  callback, an exit answers every request that waits (`Answer::Exited`), and after it a request
  is answered at once (`Answer::NotSent`): nothing is sent twice. The child is never signalled:
  closing its stdin lets it finish the request in hand and end. MinkaSyu's window
  (`MinkaSyu/gui/src/core.rs`) and MinkaLedger's new one (`MinkaLedger/gui/src/core.rs`) use it.
  The words for each failure, and whether the core is started again, stay in the app.
- **The core at the other end is `minka_ipc::server`** (`src/server.rs`, 27/12/2026): the loop
  over stdin (`requests`), a line read as a `Request`, the line that answers it (`reply`), a
  broadcast's (`event`), and the one way a line goes out (`say`, whole and flushed). MinkaSyu's
  core and MinkaLedger's are methods around it: what a refusal is, which thread answers and a
  handler that panics stay in each. MinkaThermal's service is not on it: it serves sockets, which
  must never make it wait, and it answers a line it cannot read.
- **The session socket half** (the socket itself and its methods are in `docs/agents/shojiwm.md`).
  The apps reach the ShojiWM socket through MinkaIPC, whose I/O thread hands each event (connected,
  disconnected, a reply, a broadcast) to a sink the app gives it (`IpcClient::spawn_to(path,
  sink)`, 4/12/2026; `IpcEvent::is_for` names the broadcasts an app handles). MinkaShell's,
  MinkaMon's and MinkaConf's sinks, and that of MinkaShot's daemon (`daemon.rs`, `listen`,
  5/12/2026), send them to the UI thread through the toolkit's
  `ui_channel`, so each is handled as it arrives, before the next frame, and none of them polls
  (her "please do not use the 250ms model", 4/12/2026). The shell and MinkaMon make that channel
  in their root (`start_services`), so it outlives every layer and window; their service timers
  (250 ms, 200 ms) keep what is periodic, MinkaMon's `workspaces.get` that renews its
  `windows.rects` lease included. `spawn` is the same thread with a sink into a calloop channel,
  for MinkaFX, whose own loop is a calloop one and takes the channel as an event source.
- **A program an app starts and does not speak to** (a notification, another app's window, a link
  in the browser) is started with `minka_ipc::child::detach` (12/12/2026): no stdio, a process
  group of its own, and a thread that waits for it. A bare `Command::spawn` whose `Child` is
  dropped leaves a zombie for as long as the app runs, and the shell runs for days.
  `detach_logged` is the same with the program's stderr left in the app's log: MinkaMon sends
  its signals with it, so a `kill` that is refused says so there.
- **Raising a window that is already open** is `minka_ipc::raise` (`src/raise.rs`), with the one
  rule for "in front" and the one wait for a stalled compositor (`raise::WAIT`, 2 s). An app
  does not call it for a second launch: `Instance::raise_on_launch` does
  (`minka-instance/AGENTS.md`), which is why minka-instance depends on this crate.
