# MinkaIPC

The NDJSON client every Minka app shares: `IpcClient` for the compositor's socket, `raise` to
bring an app's own window to the front, and `child` for a core that an app runs as a child
process. It depends on calloop and serde_json and never on a toolkit.

## A core as a child process (`child`)

MinkaSyu's window talks to `minka-syu serve` over the child's stdio, in the wire format of the
compositor's socket, and MinkaLedger's core speaks the same on its own. `child::Client` is the
window's side of that conversation, written once for both:

- The app builds the `std::process::Command` (the program, `arg0`, the environment) and gives
  it to `Client::start`. The client pipes stdin and stdout. Stderr stays the command's own, or
  with `Stderr::Lines` it is piped and handed over line by line, for a window that shows why
  its core gave up.
- A thread reads the child's stdout and hands each broadcast and reply, as its line arrives,
  and at the end the child's exit, to the sink the client was made with. The sink passes the
  event on to the thread the client lives on (an app's sink sends into the toolkit's
  `ui_channel`), which gives it to `Client::handle`. Nothing polls. A line that is not a
  message is passed over.
- `Client::request` gives a request an id and a callback. The reply with that id runs the
  callback. Once the child's thread has seen the end of its stdout, a request is answered at
  once with `Answer::NotSent`: nothing is kept to send later. The exit reaches
  `Client::handle` after that, and there every request the child has not answered is answered
  with `Answer::Exited`, in the order they were made. The app words those two for its user.
- Each `start` is a new generation, and what an earlier child still says is dropped. Whether
  a child that died is started again is the app's decision: MinkaSyu does after three
  seconds, with the toolkit's timer.
- `Client::close`, or dropping the client, closes the child's stdin and sends no signal. A
  core that reads its input to the end finishes the request in hand and exits by itself. The
  child's thread waits for it, so no zombie is left while the app runs.

The tests run it against fake children, `/bin/sh` scripts written under the temporary
directory.
