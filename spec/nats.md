# Nats design

Code: [`framework_nats/src/consumer.rs`](../lib/framework_nats/src/consumer.rs),
[`consumer/single.rs`](../lib/framework_nats/src/consumer/single.rs),
[`consumer/batch.rs`](../lib/framework_nats/src/consumer/batch.rs),
[`framework_nats/src/producer.rs`](../lib/framework_nats/src/producer.rs) · siblings:
[`task_executor.md`](task_executor.md)

Request/reply as an api (`#[nats_api]`, `Service`) was removed, see
[`memo/nats_api_design.md`](../memo/nats_api_design.md).

## Design decisions

### Callers do not depend on async-nats

`framework_nats` re-exports `Client` and the `jetstream` module, the only async-nats surface callers
need (connection handle, stream / consumer setup), so apps and tests depend on
`framework_nats` alone.

### Connections are named after the app

`connect` names its connection `{app}` and `NatsAppender` names its own `{app}_log_appender`, so the
server monitor (`/connz`) shows which app, and which of its two connections, each one is. `connect`
without a `System` (tests) stays unnamed; `NatsAppender` requires one.

### Consumers start as a service of `System`

`Consumer` / `BatchConsumer` start by `SystemNatsExt::start_nats_consumer(consumer, state)` /
`start_nats_batch_consumer(consumer, state)`, which add each consumer's metrics (summed in the record, see [`metrics.md`](metrics.md)) and list the
subjects of their handlers in `GET /_sys/api`, see [`api_definition.md`](api_definition.md). Message types must implement
`ApiType` and `Validator`: a consumer acks and skips an invalid message as it does an undecodable one, see [`validate.md`](validate.md#api-request-and-message).

Consumer startup takes `Arc<S>`. Single-message handlers take `(&S, Message<M>)` and batch handlers take
`(&S, Vec<Message<M>>)`. Each single-message task owns a state handle. A batch borrows state directly from the consumer loop.

### The task name is the subject

`Consumer` owns a `TaskExecutor`, and spawns every message under the subject it arrived on — the
`&'static str` handler map key, taken with `get_key_value`. There is no per-handler task name.

A `message:` prefix was tried and dropped: the executor is never shared, and the only reader of task
names is the shutdown warning the consumer logs itself (`message still running ...`), so the prefix
repeated what the line already said at the cost of an interned string and a wrapper struct per handler.

### A consumer reads each batch to its end, then drains it

Goal: a release never leaves a message unacked until `ack_wait` (30 min). `Consumer` pulls finite
batches and reads each one to its end without waiting on permits, dispatching whenever a permit is
free and queueing the rest locally; the queue is dispatched before the next pull. On shutdown the
current batch is still read to its end (within `batch_max_wait`), what is left queued is nak'd for
immediate redelivery to another instance or the next release, and in-flight handlers get 30 s;
only handlers still running then are abandoned to `ack_wait`.

- Reading never waits on permits because async-nats ends a batch at `expires + 5s` and drops what
  it still buffers; reading while blocked on busy handlers stranded the rest (the old loop).
- A batch is finite, so once it ends nothing more arrives for it and the queue is everything this
  instance holds.
- Queued messages are nak'd rather than handled locally: shutdown doesn't wait on a backlog behind
  busy handlers, and in a rolling release a running instance takes them over at once. `stream()` (continuous pull) was rejected: it re-pulls on its own, and its buffer
  cannot be drained without dropping messages still in flight (measured up to a full batch
  stranded on shutdown).
- Sizing each pull to free permits was rejected: with fast handlers it pulls a few messages per
  round trip (~6x slower).

### `max_ack_pending` is unlimited

Both consumers set `max_ack_pending = -1`: the framework already bounds in-flight messages (one
batch plus permits for `Consumer`, one batch for `BatchConsumer`), and the server default (1000) silently capped a
`BatchConsumer` batch at 1000 and made it wait out `batch_max_wait` under backlog. Consumers are
created with create-or-update, so an existing durable picks this up on restart.

### A batch frees its raw messages before the handler runs

A slow handler, e.g. a ClickHouse insert, holds only the decoded messages, not the json next to them.
`BatchConsumer` keeps the latest raw message, which the ack needs.

### One active `BatchConsumer` instance per durable

`BatchConsumer` acks a batch with one ack under `AckPolicy::All`, which also acks every lower
sequence, including messages another instance pulled from the same durable and has not finished,
so a crash there loses them instead of redelivering.

### A long lag is a warning

Lag is the age of a message when its handler starts, from the server-side publish time (the first
message of a batch for `BatchConsumer`), recorded as `nats_consumer_lag`. Over 30 s the action is a
WARN `NATS_LONG_CONSUMER_LAG`: the consumer is falling behind, and the alert is in the action of the app
that is behind, so it routes by app like any other warning. The threshold is a const
(`LONG_CONSUMER_LAG_THRESHOLD`), it moves to the consumer config once an app needs its own.

- Rejected: watching `num_pending` of every consumer from the server monitor (`/jsz?consumers=true`,
  once in `log_processor_rs`). A count needs a threshold per consumer, time does not.
- Not covered: a consumer that stopped consuming handles no message, so it warns of nothing.

### Link headers are static `HeaderName`s

`ref_id`, `client` are `HeaderName::from_static` consts. async-nats turns a `&str` key
into a new `HeaderName` on every `get` / `insert` (validate, then copy into `Bytes`), which the
consumer pays per message for each link header it reads.

### A payload is decoded to text once

The lossy utf-8 view that the message log line prints is the one `from_json` parses, so
a valid payload is scanned once and borrowed, never copied.
