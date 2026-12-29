# Action log design

Code: [`lib/framework/src/log.rs`](../lib/framework/src/log.rs),
[`log/action.rs`](../lib/framework/src/log/action.rs), [`log/span.rs`](../lib/framework/src/log/span.rs),
[`log/id_generator.rs`](../lib/framework/src/log/id_generator.rs),
[`log/stats.rs`](../lib/framework/src/log/stats.rs),
[`appender.rs`](../lib/framework/src/appender.rs) · producers:
[`web/server.rs`](../lib/framework/src/web/server.rs), [`task.rs`](../lib/framework/src/task.rs),
[`framework_nats/src/consumer.rs`](../lib/framework_nats/src/consumer.rs) · consumers:
[`framework_nats/src/appender.rs`](../lib/framework_nats/src/appender.rs),
[`log_processor_rs`](../app/log_processor_rs/src/nats/action_handler.rs) · siblings:
[`action_future_design.md`](action_future_design.md),
[`action_alloc_stats.md`](action_alloc_stats.md), [`task_executor.md`](task_executor.md),
[`action_inflight.md`](action_inflight.md), [`clickhouse.md`](clickhouse.md), [`metrics.md`](metrics.md),
[`benchmark/http_server.md`](benchmark/http_server.md)

An **action** is one unit of work an app performs — an http request, a consumed message, a scheduled
task — and it produces **exactly one** structured record when it finishes. That record is the app's
primary observability output: there is no separate per-line logging pipeline, no log level to
configure, and nothing an app has to remember to emit.

The design follows from a single constraint: **an action's record must be cheap enough to produce on
every request, in production, always on.** Everything below is a consequence — the record is built
in the task's own future with no locking, keys are static strings so nothing hashes, the trace lives in one
buffer, and the whole thing leaves the request path over a channel.

## The record

| field                                     | source                                         | notes                                                                                                    |
| ----------------------------------------- | ---------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `id`                                      | `id_generator::next_id`                        | 24 hex chars, Unix seconds + process random value + counter                                              |
| `kind`                                    | `log::action(kind, ..)`                        | `"http"`, `"sse"`, `"message"`, `"task"`, `"test"`                                                       |
| `timestamp`, `stats.elapsed`              | the action's own clock                         | `elapsed` is nanos, always stats slot 0                                                                  |
| `severity`, `error_code`, `error_message` | promoted from log lines and exceptions         | see severity promotion                                                                                   |
| `ref_ids`                                 | the caller's id, off the transport header      | how a call chain is reassembled                                                                          |
| `context`                                 | `context!(key = value)`                        | ordered key → **list** of values, queryable dimensions                                                   |
| `stats`                                   | `stats!(key = value)`, `span!`, `ActionFuture` | ordered key → `u64`, numbers that add up; `alloc_count`/`alloc_bytes`/`poll_elapsed`/`max_poll_elapsed`/`poll_count` always |
| `logs`                                    | `log!`, `warn!`, `error!`, `span!`             | the trace buffer, emitted only when it is worth keeping                                                  |

## Module order

`exception` → `time`, `number` → `appender` → `log` → `metrics` → `system`, each module only uses
the ones before it. `appender` is the sink contract: the `Appender` trait and the wire message types; it knows nothing
about `Action` or `Metrics`, which convert themselves into messages. The producer side lives in `log`:
the channel (`SENDER`) and the app/host stamped on every message (`APP_INFO`). `Severity` lives in `exception`.
`system` only wires them together.

## Lifecycle

1. `log::action(kind, ref_ids, task)` builds an `Action` held by the returned future, which makes
   it the thread's current action whenever the task is polled. The future is hand written so the
   task is stored exactly once — that is its own document, [`action_future.md`](action_future.md).
   Until it finishes it is listed by `GET /_sys/action`, [`action_inflight.md`](action_inflight.md).
2. Framework layers and app code write into it through the macros, which all go through
   `with_current`. Outside an action it returns `None` and the call is a no-op;
   this is the only "no current action" signal, and it is never an error.
3. When the task resolves, the `Action` is taken out of the future, an `Err` result
   is logged as an exception, `finish` records `elapsed`, and the action converts into an
   `ActionMessage`.
4. The message goes onto the unbounded channel to the appender daemon and the request path is done
   with it.

## Design decisions

### The action is ambient, not a parameter

`log!` and `context!` are callable from anywhere inside the action's scope with no plumbing, which
is what makes it realistic for a framework layer, a controller and a library call to all write into
the same record. The cost is that it works only inside the scope — a `tokio::spawn` inside an action
starts a fresh, empty context, and code that needs one there uses `spawn_action!`, which opens its
own `"task"` action and links back to the parent through `ref_ids` rather than trying to inherit
the record itself.

`RefCell<Option<Action>>` rather than `Mutex`: an action belongs to one task, contention is
impossible; `None` once the action is finished.
The only reentrancy is a `log!` from a `Display` impl that is being passed _as an argument to_ `log!`:
the action is already borrowed, so the nested call is skipped (as outside an action) rather than panics.
The same holds for `context!`, `stats!`, spans, `trace()` and `current_action_id()`.

### Logging adapters own messages; Action owns context storage

`context!` formats its trace message, then `Action::add_context` truncates each `ContextValues`
entry and appends it to structured context. Trace messages use the message limit; stored context
values use the separate context limit.

HTTP middleware uses `log!`, `context!`, and `stats!` at each call site. Malformed forwarded
addresses reject the request with `BAD_REQUEST`, see [http_server.md](http_server.md). The HTTP
batching experiment was removed after benchmark review: no demonstrated benefit warranted the extra call-site code. See [HTTP tuning](../plan/http_tuning.md).

### Three shapes, because they are read three different ways

`context` is **dimensions you filter and group by** (url, client_ip, path). `stats` are
**numbers that sum and average** (elapsed, bytes, span counts). The trace is **prose you read when
something already went wrong**. Collapsing them into one bag of strings would mean the query side
has to guess which is which, so they stay separate all the way to storage —
[`log_processor_rs`](../app/log_processor_rs/src/nats/action_handler.rs) lands them in
`context`/`multi_context`, `stats` and a separate `trace_rs` table.

Every `context!` and `stats!` call also writes its own `[context]`/`[stats]` line into the trace, so
a trace read on its own is self-contained.

### Keys are compile-time literals, so nothing hashes and nothing allocates

`context!`, `stats!` and `span!` take an identifier or a literal and go through `stringify!` /
`concat!`; `span!("db")` builds `"db_elapsed"` and `"db_count"` at compile time. The storage is
therefore an ordered `Vec` of `(&'static str, _)` pairs, not a `HashMap`: an action carries on the
order of 20 keys, so `add_stat`'s linear scan beats hashing a string on every write, and the
insertion order that a person reading the record expects is preserved for free.

A dynamic key is deliberately not supported. It would force owned keys and hashing on every action
to serve a case that has not come up.

### Stats accumulate, context appends

`add_stat` adds into an existing key; two `span!("db")` blocks produce one `db_elapsed` total and
`db_count=2`. `context!` appends, so a repeated key appears twice rather than silently overwriting.
Numbers are aggregates; dimensions are observations.

Slot 0 of `stats` is reserved for `elapsed` at construction, so it always leads the record and the
vector allocates exactly once.

### Allocation stats are always on, and attributed per poll

`alloc_count` and `alloc_bytes` come from framework's counting `#[global_allocator]`, installed
unconditionally, which charges each action the counter delta over its own polls. Design, cost and the limits of the attribution:
[`action_alloc_stats.md`](action_alloc_stats.md).

### Poll stats show how long an action held a worker

`ActionFuture` times every `inner.poll`: `poll_elapsed` (nanos, summed), `max_poll_elapsed` (the
longest one) and `poll_count`. Time
spent `Pending` — IO wait and waiting to be scheduled again — is outside the window, so
`poll_elapsed` is the action's own synchronous work (cpu, blocking syscalls, std mutex waits, and any
cpu throttling that hit mid poll). `elapsed - poll_elapsed` is the time spent off the worker, and
`max_poll_elapsed` separates one long blocking poll from many short ones: it is how long the action
kept a worker from the runtime, and above 1s the action warns with `SLOW_POLL`. Time inside
`task::block_in_place` is included, and also reported by the span `block` as `block_elapsed` and
`block_count`: [`tokio.md`](tokio.md). Runtime-wide saturation is `MetricsCollector`'s job,
[`metrics.md`](metrics.md).

### The trace is always collected and rarely emitted

Every action accumulates its full trace. It is attached to the message only when
`flush_trace()` — the action ended in an error, or something called `log::trace()`. A successful
action's buffer is dropped.

Collection cannot be made conditional on the outcome, because **the outcome is known last**. An
error at the end of a request is exactly when the header and cookie lines from its start are worth
having, and those were written before anything knew the request would fail. `TraceAppender`
discarding every successful trace is not a reason to stop collecting — it is the reason the
collection has to be cheap, which is what the cost section below is about.

### One `String` buffer, not a `Vec<String>`

Lines are appended into a single `String` (initial capacity 2 KB, fits a typical http action with browser
request headers, so it does not realloc and copy) separated by `'\n'`. Emitting it
is then a move, not a join, and a trace of 200 lines costs one growing buffer instead of 200
allocations. Consumers that want lines back split on `'\n'`; `ConsoleAppender` writes the whole buffer to stderr
in one write.

`Span::clear()` exploits the same layout: a span records the buffer offset where it started, and
`clear()` truncates back to it, so a long loop can keep the last iteration's trace without letting
the buffer grow without bound. It is guarded on a char boundary — a crossed (non-nested) span can
hold a stale offset, and truncating mid-char would panic.

### The fixed parts of a line are written as bytes, not formatted

Every line carries the same `MM:SS.NNNNNNNNN ` elapsed prefix, and an action's header carries an
rfc3339 timestamp. Both are built into fixed byte buffers and pushed in one go, the same trade the
action id makes: `core::fmt`'s padding path is a measurable share of the profile at one action's
line rate, and the rfc3339 form no longer needs the temporary `String` `to_rfc3339` returns.

The output is unchanged, and both are pinned by a test that compares against the `format!` they
replaced. `DateTime::write_rfc3339` takes the written length from what its cursor consumed rather
than from the count `time`'s `format_into` returns, which leaves out the subsecond digits.

### Every limit truncates in place and says so

| limit                   | value  | applies to                       |
| ----------------------- | ------ | -------------------------------- |
| `MAX_LOG_BYTES`         | 512 KB | the whole trace buffer, **soft** |
| `MAX_LOG_MESSAGE_LEN`   | 10,000 | one log line's message           |
| `MAX_CONTEXT_VALUE_LEN` | 1,000  | one context value                |
| `MAX_ERROR_MESSAGE_LEN` | 200    | the record's `error_message`     |

All of them cut on a char boundary and append `...(truncated)`, which is appended **only when
something was actually cut**, so a value at exactly the limit is not misreported as truncated.

A log line's message is bounded **while it is formatted**: the writer stops at the limit, so a
megabyte body logged with `log!` costs 10,000 bytes of copying and buffer growth, not a megabyte.

The buffer cap is soft and deliberately so: once it is reached a `...(log limit reached)` marker is
written once, and after that **`Severity::Error` lines still go in** while everything else is
dropped. An action that produced a megabyte of trace and then failed is the case where the trace
matters most, and a hard cap would drop precisely the line that explains it.

### Sensitive values are masked when the trace is flushed

See [`log_mask.md`](log_mask.md).

### Severity is promoted, the highest one wins and keeps its error

An action starts at `Info`. A `warn!`, `error!` or logged exception promotes the action's severity
and sets `error_code`/`error_message`; a later, lower-severity line does not replace what a higher
one recorded. The action's severity is therefore the worst thing that happened in it, and
`error_code` identifies that same thing rather than whatever happened last.

An exception's `error_message` comes from the exception itself, not from the log line — the line
carries the backtrace too, which does not belong in a queryable field.

A `warn!`/`error!` message that sets the error is formatted twice, once into the trace and once for
`error_message`, the second pass bounded to its max length. Simpler than cutting it out of the trace,
and the two only differ for a `Display` impl that holds state, which the lint `stateful_display` forbids.

### An error code is an `ErrorCode` const, declared once in an `error_code` module

`exception!(code = ..)`, `warn!`/`error!(error_code = ..)` take `framework::exception::ErrorCode`, a
`Copy` newtype over `&'static str`, not a string literal. Each crate declares its codes as consts in
an inline `mod error_code`, so the codes read as one list and callers and tests refer to the const
instead of repeating the string. An app or a single-purpose lib crate has one, in `main.rs`/`lib.rs`.
`framework` holds several subsystems, so each declares its own in its module file
(`web::error_code`, `http::error_code`, `validate::error_code`, ..). Inline rather than an
`error_code.rs`: the codes are reviewed beside the module they belong to. `cargo lint` enforces it
(`error_code_outside_module`, see [`lint.md`](lint.md)). A const is `pub` only when another crate
matches on it.

It is a newtype, not an enum: the set is open. Codes cross crates, and arrive from other services in
an `ErrorResponse` (`code: Option<ErrorCode>`, interned as it deserializes), so no enum could be exhaustive. The consts
still work as `match` patterns, which is all the rare code-specific handling needs.

### `exception!` takes its options first, then a `format!` message

`exception!(severity = .., code = .., source = .., "message, key={}", value)`: each option is
optional, in that order, and the rest is passed to `format!` as written. The message is a literal
format string, as in the `log!`/`warn!`/`error!` macros, so a call site never wraps it in `format!`.
The options lead because `format!` already owns `name = value` after the literal.

`severity` is written as the bare variant (`severity = Warn`): the macro brings the `Severity` variants
into scope for that one expression, so no call site imports them and `Severity::Warn` stays the form
everywhere else. A name the file imports itself wins over the variant, e.g. `Error` as the
`std::error::Error` trait, and then the call site qualifies it.

`validation_error!(severity = .., "message, key={}", value)` has the same shape, with the code fixed to
`VALIDATION_ERROR` and the severity defaulting to warn.

### An exception records where it was created, including by `?`

`Exception.location` is a `&'static Location` taken with `#[track_caller]`: the `exception!` call
site, or the `?` that converted a foreign error (`From<T: Error>`). A bare `?` on an `io::Error` is
the case with no message of its own, so the location is what makes it traceable. It is the first
conversion point only; `?` on a `Result<_, Exception>` passes the exception through untouched.

- The cost is one hidden pointer argument on the error path and a 24 byte static per converting `?`.
- The caller is lost when the conversion is passed as a function value (`map_err(Exception::from)`),
  the location is then a file inside `core`. Use `?`, `.into()`, or `exception!(source = err, ..)`,
  which convert at the call site.
- It prints as `file:line:column`; `log!` lines keep their `file:line` string built by `concat!`.

### The appender is a daemon behind an unbounded channel

The producing task does a `send` and moves on; a single daemon owns the `Appender` and awaits it. An
action is never written from the request path, so a slow log sink cannot become a slow app.

The channel is **unbounded** because the alternative is worse: a bounded channel either blocks the
request (the thing this design exists to avoid) or drops records silently. An app that produces
records faster than its appender drains them has a capacity problem that back-pressuring the log
would hide rather than fix.

Shutdown closes the channel and keeps looping until it is drained, then calls `flush()` — buffered
appenders (`NatsAppender` doesn't wait for the server) need that call or their last
messages die with the runtime.

`SENDER` is a `OnceLock` set by `start_logger`. Before it is set — early startup, unit tests — the
action is simply not emitted; nothing panics.

### Shutdown has three steps

| Step | What stops | How |
|---|---|---|
| services, `start_service` | http server, consumers, scheduler | their token is cancelled, then waited for |
| executor | tasks of `spawn_action!` | takes no new task, waited for up to 15s |
| daemons, `start_daemon` | logger, metrics collector, nats producer | their token is cancelled, then waited for, all at once |

Each step only uses the ones after it: a service spawns tasks until it ends, both log and send. A daemon doesn't depend on
another one, so it must not log an action once it is told to stop, the logger may not take it anymore; it prints to the
console. The executor is a step of its own as it has no token to wait for: it rejects tasks, has a timeout, and names what is left.

### Action ids follow the ObjectId layout

Action and metrics ids use 24 uppercase hex characters. The first 4 bytes encode Unix seconds,
followed by 5 random bytes generated once per process and a 3-byte counter with a random starting
value. The counter wraps every 16,777,216 ids. Uniqueness across processes is probabilistic.
Ids sort by second. Use the separate millisecond timestamp for finer ordering.

The id stays in a fixed buffer (`id_generator::Id`, `Copy`) for the life of the action and only becomes a
`String` in the message. The in-flight dump reads it while the
action is mutably borrowed, which a copy outside the action allows and a heap string does not.

### Locally produced metadata is borrowed, scalar context values are inline

`ActionMessage` holds `Cow<'static, str>` for `app`, `host`, `kind` and every context/stats key, and
`ContextValues = SmallVec<[String; 1]>` for context values. The action's `context` and `stats`
vectors are then **moved** into the message rather than rebuilt.

This is the one place the record's shape is driven by cost rather than by how it is read. Everything
it borrows is already `'static` or process-lifetime: keys come from `stringify!`/`concat!`, `kind`
is a `&'static str`, and the system `Context` (`app`, `host`) is set once at `System::init` and
lives until exit. The `Cow` is what lets a _deserialized_ message still own its strings, which is
what `log_processor_rs` receives off nats.

Per action this removes `2·(scalar contexts) + (stats keys) + 5` allocations — one vector and one
key string per scalar context, one key string per stat, plus `app`, `host`, `kind` and the two
rebuilt vectors. For a benchmark get (6 contexts, 2 stats) that is 19; a post adds
`request_content_length` and saves 20, measured with
[`benchmark/http_server.md`](benchmark/http_server.md).

### The wire format is fixed: a context value is always an array

`ContextValues` serializes as a json array even for the single value that it stores inline, so the
representation change was invisible on the wire and no stored data or downstream schema moved.
Collapsing a single value to a scalar happens **at the edge, per consumer**, where it is a display
choice: `ConsoleAppender` prints `key=value`, and `log_processor_rs` routes single values to `context` and the rest to `multi_context`.

Doing it in the message instead would make the field's json type depend on the data, which every
consumer would then have to handle — for a saving that only defers an allocation to the reader.

## Behaviour and invariants

- **An action that never resolves is never recorded.** A cancelled or dropped task emits nothing;
  the record is written from the completion path.
- **Every macro is a no-op outside an action**, including `log::trace()` and `Span`'s `Drop`.
- **`Span` is a guard**: its stats are added when it drops, so its `elapsed` includes everything up
  to the end of its scope, and an early return still records it.
- **A `Span` that did not open does not close**: created outside an action, or nested in a log call,
  it writes no end line and no stats, even if it is dropped inside an action.
- **`/health-check` opens no action at all.** A load balancer probing every second would otherwise
  dominate the record volume with nothing to learn from.
- **An HTTP action finishes when middleware returns the handler's response.** Its elapsed time
  includes request body reads in the handler, but excludes response body transmission and detached
  work. Later streaming failures are outside the completed action; see [`http_server.md`](http_server.md).
- **HTTP `client` and `ref-id` headers are optional logging metadata.** Values that cannot be
  read as header text are omitted from the corresponding context/reference fields without
  rejecting the request.
- **Context and stats keep insertion order** end to end, into the ClickHouse `Map` column, which
  stores an array of tuples.
- **The record is produced exactly once per action**, even on error — the error path adds fields, it
  does not add a second record.

## Downstream

| appender          | output                                                                   |
| ----------------- | ------------------------------------------------------------------------ |
| `ConsoleAppender` | one `ACTION: ..` line on stdout, trace on stderr                         |
| `TraceAppender`   | nothing but the trace, on stderr — used where the record is not wanted   |
| `NatsAppender`    | the `ActionMessage` json on `log.action`, plus console output for errors |

Apps use `NatsAppender`; `ConsoleAppender` is only for `log_processor` / `log_processor_rs`, which
cannot ship their own logs through the pipeline they run. The daemon writes stdout synchronously
on a worker, which is acceptable because console output is at most two writes per action (record
line, joined trace). There is deliberately no per-line appender (a gcloud json entry per trace line
was removed): it turned one traced action into up to 2,000 blocking writes. The channel stays
unbounded, logs are never dropped.

`log_processor_rs` consumes `log.action` in batches and writes `action_rs` (one row per action) and
`trace_rs` (one row per traced action), splitting single from multi-valued context, and single from
multiple `ref_id`s, so the common case stays a scalar column.

### The row borrows from the message, the same way the message borrows from the action

`ActionRow` holds `&str` and slices into the `ActionMessage`, and the `Map` columns serialize
straight from the message's own ordered `(key, values)` pairs rather than a `HashMap` built per row.
So a batch costs one `Vec` of rows and nothing else — the ordered `Vec` the record has carried since
`context!` wrote into it reaches clickhouse unchanged, order included. Why the client supports this
and what it costs is in [`action_inflight.md`](action_inflight.md), [`clickhouse.md`](clickhouse.md).

One consequence is visible in the data: a context key an action set twice is two map entries rather
than one, where the `HashMap` used to keep only the last.

### Framework keys are reserved by convention

Context and stats use flat keys shared by the framework and applications. All applications are
under our control and must not reuse framework-generated keys: for example, `client` in context,
`elapsed`, `alloc_count`, `alloc_bytes`, `poll_elapsed`, `max_poll_elapsed` and `poll_count` in stats, and performance-counter keys such as `db_count`
and `db_elapsed`. This also
applies to Java core-ng messages handled by `log_processor`.

Consumers rely on this convention and do not validate collisions, deduplicate entries, or preserve
overwrite precedence between application and framework values. This deliberately trades collision
handling for simpler serialization and lower allocation and hashing costs. A collision violates the
producer contract; which value wins is not a supported application behavior. Repeated application
context keys remain supported as described above.

## Cost

Measured on the http server benchmark, which exists for exactly this question; method in
[`benchmark/http_server.md`](benchmark/http_server.md). Two things are worth carrying here:

- Action logging is the framework's largest own share of a request. The header and cookie lines are
  formatted into the buffer on every request, and `core::fmt::write` plus `String::write_str` are
  ~2% of on-cpu time between them even when `TraceAppender` then discards the result.
- Writing the fixed parts of a line as bytes cut `log_line` and its callees from 4.34% to 2.96% of
  non-parked samples on the nats api benchmark (removed, see
  [`memo/nats_api_design.md`](../memo/nats_api_design.md)).
- The allocation tuning above removed 19–20 allocations per request, about 27% of the total, for
  ~1.5% (get) to ~2.7% (post) less server cpu per request. Allocation counts are deterministic and
  settled it; cpu time alone could not have.

## Known gaps

- **No regression guard on the record's cost.** Every action carries its own allocation counts,
  but nothing fails when they go up; noticing is still a person comparing two reports. The counts
  and what they cost: [`action_alloc_stats.md`](action_alloc_stats.md).
- **Per-line trace overhead remains.** HTTP logging uses the normal current action adapters after
  the [batching experiment](../plan/http_tuning.md) did not justify its extra code. Each accepted
  trace line still reads the clock; sharing timestamps would change the timing shown in traces.
- **The trace is collected even when no appender could ever emit it.** There is no way for an
  appender to declare that it never wants traces, and `flush_trace` is decided after the fact.
- **Context values are capped per value, not per action.** An action setting many large values can
  still produce a large record, and only the trace buffer has an overall ceiling.
