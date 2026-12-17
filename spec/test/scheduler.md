# Scheduler e2e test

Run `cargo test -p scheduler_test`, no external service needed. Code: [`test/scheduler_test`](../../test/scheduler_test),
design: [`task_executor.md`](../task_executor.md), [`api_definition.md`](../api_definition.md).

No test waits on the wall clock, the two ways a job runs are covered apart:

- `schedule_test`: the scheduler runs on a current thread runtime with a paused clock (tokio `test-util`), on a
  `spawn_blocking` thread, as `#[e2e_test]` is multi thread and that thread is outside the test action. The
  scheduler only sleeps between firings and an idle paused runtime skips to the next timer, so days of schedule
  take milliseconds; nothing else may wait in that runtime (no io, it would time out at once). Covers `api()`,
  fixed rate (first run after the initial delay, then exactly one interval apart), daily (the time and date in
  the scheduler timezone, one day apart), and that the state is released once the scheduler stops.
- `trigger_test`: jobs run through `PUT /_sys/job/trigger`, served by `routes()` on a loopback port, with a daily
  schedule 12 hours away. Covers `202` without waiting for the job, the scheduled time (now, in the scheduler
  timezone), concurrent runs of one job, unknown job `404`, and shutdown: triggers are rejected while the
  scheduler still waits for the running jobs, which complete.

`Scheduler::api` / `routes` / `start` are `pub` for these tests and for an app wiring the scheduler by hand,
as with the nats `Consumer`.
