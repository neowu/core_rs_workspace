# Tokio runtime behaviour

Examples: [`test/nats_test/examples/busy_handler.rs`](../test/nats_test/examples/busy_handler.rs),
`/run` in [`app/demo/src/web.rs`](../app/demo/src/web.rs) · siblings:
[`action_inflight.md`](action_inflight.md), [`thread_dump.md`](thread_dump.md),
[`task_executor.md`](task_executor.md), [`http_server.md`](http_server.md)

Apps run on one tokio multi-thread runtime (`#[tokio::main]`), shared by the http servers, the
consumers, the scheduler and the executor. This is what that runtime does when a handler holds a
worker thread, and how CPU heavy work is written so it does not.

## There is no IO thread

Tokio has no thread pool for IO separate from the one running tasks. The IO and timer driver
(epoll / kqueue and the timer wheel) is one object shared by all workers:

- An idle worker parks on the driver if it is free, the other idle workers park on a condvar.
- When an event arrives, the worker holding the driver wakes the task and runs it itself.
- It only wakes another worker to take the driver over when it has more than one task queued.

So on an idle server the task that handles a new event runs on the worker that was polling for
events, and a task spawned from it lands in that same worker's queue, one at a time, never reaching
the "more than one" that wakes a sibling.

## A handler holding a worker stalls the whole runtime

If that task does not return to the runtime (CPU loop, blocking call, contended `std` lock), nobody
polls the driver until it does. Every other worker is asleep on a condvar with nothing to wake it:

- no connection is accepted and no request or message is read, on any port or client
- no timer fires: `sleep`, timeouts, scheduler ticks, metrics collection
- `/_sys/action` and `/_sys/thread` are not read either, the sys port is on the same runtime

It ends when the handler yields. The trigger does not matter, the same happens from an http request,
a nats or kafka message, or a job. `tokio::spawn` / `spawn_action!` do not move the work away: the
spawned task is queued on the same worker.

Under steady load it is mostly masked, a busy worker is rarely the one on the driver and the others
take it when they next go idle. It shows on a quiet server, and whenever all other workers happen to
be parked.

Measured on tokio 1.54.1, macOS aarch64, one request busy for 3s then a second one 300ms later:

| handler | second request | 50ms timer |
|---|---|---|
| inline in the connection task | 2.7s | 3.0s gap |
| `tokio::spawn`, awaited or detached | 2.7s | 3.0s gap |
| spawned onto a second runtime | 0.4ms | no gap |
| `enable_eager_driver_handoff` | 0.3ms | no gap |

A nats handler busy for 10s: `/_sys/action` sent 1s in returned after 9s, without the action.

## CPU heavy work goes in `block_in_place`

```rust
let result = framework::task::block_in_place(|| heavy(&input));
```

The worker hands its scheduler core, with its queue and its turn on the driver, to another thread,
then runs the closure where it is. The framework function wraps tokio's in the span `block`, so the
action has `block_count` and `block_elapsed`, and Clippy `disallowed_methods` rejects tokio's own
outside it. Why this and not `spawn_blocking`:

| | `block_in_place` | `spawn_blocking` |
|---|---|---|
| runtime keeps serving | yes | yes |
| `/_sys/action` | `running`, stack in `/_sys/thread` | `suspended` |
| `log!` / `context!` in the closure | written to the action | lost, the action is not on that thread |
| closure | borrows from the handler | `'static + Send` |

Limits:

- A thread handoff per call, for work of milliseconds or more, not for every small computation.
- No cap on CPU: each concurrent call is one more busy thread. Bound it with a semaphore if needed.
- Other branches of the same task (`join!`, `select!`) stop for its duration.
- Panics on a current thread runtime.

Blocking calls that are not CPU work keep using `spawn_blocking` where the framework already does
(file open, DNS), they log nothing and need no action.

## Finding the handler that held a worker

`ActionFuture` times every poll of an action ([`action_log.md`](action_log.md)). The longest one is
the stat `max_poll_elapsed`: how long the action held a worker without returning to the runtime, and
so the longest stall it can have caused. Above 1s the action logs a warning with error code
`SLOW_POLL`.

- Time inside `block_in_place` is still poll time, the closure runs inside the poll. An action with
  `block_elapsed` close to its `max_poll_elapsed` declared the long poll and stalled nothing; it
  warns all the same. Taking that time out of the poll is left until real applications show it.
- It is wall time: a blocking call or a contended lock counts like a CPU loop, and so does CPU
  throttling that hit mid poll.
- It is an upper bound. The runtime only stalled if that worker held the driver while the others were
  parked.
- Code outside an action (a bare `tokio::spawn`) is not timed.

## Known gaps

- **Only covers work identified in advance.** A handler nobody expected to block still stalls the
  runtime, and takes the diagnostic endpoints with it. `SLOW_POLL` names it once it finishes; nothing
  reports a stall while it lasts.
- **Eager driver handoff is not enabled.** `Builder::enable_eager_driver_handoff` (tokio 1.54) makes
  the worker leaving the driver wake another one before it polls a task, which removes the stall for
  sockets and timers without touching handlers. It is an unstable API: `--cfg tokio_unstable` and an
  explicit runtime builder in place of `#[tokio::main]`.
- **A separate IO runtime was not taken.** Accepting and serving connections on one runtime and
  running handlers on another isolates http from handlers, at one cross thread hop per request; the
  handlers' runtime still stalls its own timers and client sockets.
- **A `running` action shows no trace**, only its stack: [`action_inflight.md`](action_inflight.md).
