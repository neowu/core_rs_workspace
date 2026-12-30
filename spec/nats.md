# Nats design

Code: [`framework_nats/src/client.rs`](../lib/framework_nats/src/client.rs),
[`connection.rs`](../lib/framework_nats/src/connection.rs),
[`link.rs`](../lib/framework_nats/src/link.rs),
[`protocol`](../lib/framework_nats/src/protocol),
[`jetstream.rs`](../lib/framework_nats/src/jetstream.rs),
[`producer.rs`](../lib/framework_nats/src/producer.rs),
[`producer/delivery.rs`](../lib/framework_nats/src/producer/delivery.rs),
[`appender.rs`](../lib/framework_nats/src/appender.rs),
[`consumer.rs`](../lib/framework_nats/src/consumer.rs),
[`consumer/single.rs`](../lib/framework_nats/src/consumer/single.rs),
[`consumer/batch.rs`](../lib/framework_nats/src/consumer/batch.rs),
[`consumer/puller.rs`](../lib/framework_nats/src/consumer/puller.rs),
[`consumer/acker.rs`](../lib/framework_nats/src/consumer/acker.rs) · siblings:
[`task_executor.md`](task_executor.md), [`postgres.md`](postgres.md), [`valkey.md`](valkey.md)

Request/reply as an api (`#[nats_api]`, `Service`) was removed, see
[`memo/nats_api_design.md`](../memo/nats_api_design.md).

## Design decisions

### Own client over a tcp socket, no driver

A socket and the text protocol, as [`framework_postgres`](postgres.md) and [`framework_valkey`](valkey.md).
It replaced `async-nats`: apps use a small part of it, it brought about 70 more crates into an app, and its background
task hid what happens to a message. An ack was only queued in memory, so a lost one was never an error, a batch was
dropped at `expires + 5s` whatever was still buffered, and a lost connection was not logged.

A connection has one subscription, its inbox, and no background task: whoever uses it reads it, and answers the pings
of the server on the way. Reads and writes are cancel safe, so a consumer can wait for a message and a permit at once.

Not supported until needed: TLS, credentials, plain subscriptions, push and ordered consumers, key value and object store.

### Any server of the cluster will do

The servers route to the leader of a stream, so the client doesn't know leaders. The url lists servers,
`nats://nats-0:4222,nats://nats-1:4222`, connections are spread over them, and one that can't be reached is skipped.
Servers the cluster announces are ignored: list them, or use a dns name.

Reconnecting is opening another connection, there is no subscription to restore. While a leader is elected, a request
fails or times out after 10 s, and the caller decides about a retry; a producer and a consumer retry themselves.

`StreamConfig::replicas` is 1 by default, which loses the stream with its server, also in a cluster.

### An app starts without nats

Nothing connects before it is needed, so an app doesn't depend on the order it is started in, or on the log server.

- The producer and the appender connect with their first message, until then what they get waits in their queue.
- A consumer creates its durable once it starts, retried every 5 s for any error, as a failed pull. It used to panic, which only
  ended its own task: the app went on without the consumer.
- Setup an app does itself, e.g. `create_or_update_stream`, returns the error, the app decides, `log_processor_rs` doesn't start.
- The cost: a wrong host doesn't fail a release anymore, it is a WARN or ERROR on the console. An invalid url still panics.
- The size limit of a message is the one of the server, known once connected. One over it that was queued before is given up after 1 min.

### One task, one connection, no pool

`Client` only knows the servers. Each task that uses nats owns a `Link`, a connection nobody else reads or writes:

| Task | Role in the name | What outlasts a failure |
| --- | --- | --- |
| producer | `producer` | the queue; a message is sent again for 1 min since its first send |
| `NatsAppender` | `log_appender` | the queue, with an attempt every second |
| consumer, pull | `{durable}` | the next pull, after 5 s |
| consumer, acks | `{durable}:ack` | the acks are sent again for 30 s; none for a batch consumer without ack |

- The producer and the appender keep messages until their queue is full, or shutdown gives up after 10 s, not by the length
  of the outage. The queues are limited in bytes: over the memory limit of a pod the process is killed, with all it holds.
  A full queue takes up to about twice its limit, what the buffers of the json have allocated.
- One rule for all of them: a failure of any kind drops the connection, the next use opens another one. So what is still
  on the way for a failed call never mixes with the next. Only the retry differs, and belongs to the task.
- A task reads its connection while it waits, which answers the pings of the server and notices a close at once. The
  appender can't, the logger calls it: it answers them before each message, metrics come every 5 s.
- Acks have their own connection: the one of the pull is read for messages, a flush on it would have to sort them out.
- Setup (streams, consumers, consumer info) opens a connection per request, it is rare and at startup.
- The name in the server monitor (`/connz`) is `{app}:{role}`, `{app}:setup` for setup. Without a `System` (tests) there is
  no app.

Rejected: a pool. It suits callers that wait for a reply each, as with a db. Here one task per role sends for all callers, a
pool would add a round trip per message and lose their order.

### `send` queues, one task sends

A caller doesn't need the result of a publish to go on, unlike a query, so `Producer::send` is not async: it queues the
message and returns. One task per producer sends what is queued over one connection without waiting for the ack before, so
there is no api for many messages, a loop of `send` is batched. An error of `send` is only what the caller can act on: too
large, or the queue (128 MB) is full, as in a long outage.

- A message is sent again until the stream acks it, for 1 min since it was first sent. One that was never sent doesn't expire,
  it can't be stored twice, so an outage only costs what was on the way, once it takes over a minute.
- A reply without the sequence of the stream is not an ack, e.g. of a subscriber on the same subject. A message has an id
  (`Nats-Msg-Id`), the stream stores it once within its duplicate window (2 min by default), so the timeout has to stay below it.
- One given up is printed to the console with its id, ref id and payload, to send it again by hand, so unlike the action
  log it is not masked. It is not an action: a final failure of a background task is rare, with a network issue the
  action log doesn't get out either, and the logger stops at the same time.
- The action id goes with the message as `ref_id`, which links the action of the consumer to it. `send` has no span: it only
  queues, so there is no time worth recording, and `nats_write_messages` has the count.
- At most 1000 messages wait for an ack: a server drops messages once too many wait for one stream. They keep the
  order of `send`, except one that is sent again.
- No ack within 5 s is a failed connection, the next one goes to another server of the url.
- It is a daemon of `System`, stopped after the services and tasks that send, see
  [`action_log.md`](action_log.md#shutdown-has-three-steps); what isn't stored after 10 s is given up, also while it connects to a
  server that doesn't answer.

What is queued is lost with the process. Something that must never be lost with the db change it belongs to needs a table written
in the same transaction and published from there.

Rejected:

- waiting for the ack in `send`, over a pool: it blocks the caller for a result it only logs, at 50 callers it sent 70k
  messages/s of 1 KB, the queue about 150k.
- sending a group and waiting for all its acks before the next: simpler, half as fast on a stream with 3 replicas.

### The log appender queues while the server is down

A message that can't be published waits in the queue of the appender (64 MB), with one attempt a second, made when the
next message comes, metrics do every 5 s. So `append` doesn't wait for the server, except for an attempt (10 s if the server
is silent), and errors still get to the console during an outage. One that is given up is printed to the console with
its payload: the queue is full, it is too large, or shutdown can't send it.

Rejected: a limit on the channel of the logger, with an appender that retries until it works. The errors behind the
message it retries would not be on the console until the server is back, when they are needed most.

A message has no reply subject, so the stream doesn't ack it, and it is written without waiting for the server, only the flush at
shutdown does: what is on the way when the server dies is lost, which is fine for a log. It is apart from `Producer` for
that, one connection handles about 300k actions/s.

### Consumers start as a service of `System`

`Consumer` / `BatchConsumer` start by `SystemNatsExt::start_nats_consumer(consumer, state)` /
`start_nats_batch_consumer(consumer, state)`, which add each consumer's metrics (summed in the record, see [`metrics.md`](metrics.md)) and list the
subjects of their handlers in `GET /_sys/api`, see [`api_definition.md`](api_definition.md). Message types must implement
`ApiType` and `Validator`: a consumer acks and skips an invalid message as it does an undecodable one, see [`validate.md`](validate.md#api-request-and-message).

A subject with two handlers in the app panics at startup, see [`api_definition.md`](api_definition.md).

Consumer startup takes `Arc<S>`. Single-message handlers take `(&S, M)` and batch handlers take
`(&S, Vec<M>)`: only `Subject<M>` has the type, and a handler is registered for one subject, so there is no message
around the payload to tell which. Metadata a handler needs one day changes its signature. Each single-message task owns a state handle. A batch borrows state directly from the consumer loop.

### The task name is the subject

`Consumer` owns a `TaskExecutor`, and spawns every message under the subject it arrived on — the
name of its `Subject`, a `&'static str`. There is no per-handler task name.

A `message:` prefix was tried and dropped: the executor is never shared, and the only reader of task
names is the shutdown warning the consumer logs itself (`message still running ...`), so the prefix
repeated what the line already said at the cost of an interned string and a wrapper struct per handler.

### An ack waits for the connected server, not for the consumer

A flush after the acks tells that the connected server got them. One that fails is an error of the action,
`NATS_ACK_FAILED`, and shutdown waits for it. The message is redelivered after `ack_wait`.

It fails only after 30 s of retries, on new connections: an ack belongs to the message, not to a connection. Without them a
restart of the server while a handler runs had its whole batch handled again after `ack_wait`. A nak is sent the same way.

The leader of the consumer handles an ack later, from a queue, so one lost in a failover is not an error, and the message
is redelivered all the same. Rejected: a reply per ack (double ack), it adds a message per ack only to report that.

One task per consumer sends them, the acks that wait at the same time share one write and one round trip.

- `Consumer`: handlers end independently. A round trip per ack handled 65k messages/s, this 260k, the same as unconfirmed
  acks of `async-nats`.
- `BatchConsumer` acks each message of a batch, in one write that shares one round trip: 4 to 15 ms for 5,000 messages.

`AckPolicy::All`, one ack per batch at about 1 ms, was rejected: it also acks what is delivered and not handled, by
another instance, or on the way when a connection fails in the middle of a batch, so those messages were lost.

### A batch consumer can go without acks

`BatchConsumerConfig::ack`, true by default. Without it the durable has ack policy `none`: a message is done once the server
sent it, so there is no ack task or connection, and the server tracks nothing per message; with replicas it doesn't
confirm a delivery with the other servers first either.

- Lost for good is a batch whose process is killed before it is handled, and what is on the way when a connection fails.
  Never handled twice either. A normal shutdown loses nothing, a batch always completes.
- It is for data where a gap is fine, e.g. logs. It saves work rather than time: the acks of a batch take a few ms.
- `Consumer` always acks: at shutdown it naks what it has queued, which needs them.
- The server rejects another ack policy for an existing durable, an ERROR every 5 s; use a new name, or delete it first.

### The next batch is fetched after the handler

Fetching the next batch while a handler runs was left out: it makes up for the acks when a consumer is behind, does nothing
when it isn't, and holds two batches in memory.

### A pull ends by count, not by its status

With replicas the server confirms a delivery with the other servers before it sends the message, but not the status that ends
the pull, so the status overtakes some or all of the messages. It tells how many the server didn't deliver
(`Nats-Pending-Messages`), the puller reads on until the others arrived. Ending at the status stranded them until `ack_wait`.

### A failed pull is retried after 5 s

Also if the server ends the pull with an error (consumer deleted, leader changed, server shutdown), or is silent for 5 s after
`expires` and after the last message. What was read before the failure is handled.

The retry is on another connection: it may reach a server that works, and what still arrives for the failed pull doesn't
mix with the next one. That is redelivered after `ack_wait`, or lost without ack.

### A pull is limited to 32 MB

A batch is held in memory, and the server closes a connection once 64 MB (`max_pending`, its default) wait to be sent on
it. A batch that reaches the limit ends early, the next pull follows at once. A single message over the limit is a failed
pull, the default `max_payload` of a server is far below.

### A consumer reads each batch to its end, then drains it

Goal: a release never leaves a message unacked until `ack_wait` (30 min). `Consumer` pulls finite
batches and reads each one to its end without waiting on permits, dispatching whenever a permit is
free and queueing the rest locally; the queue is dispatched before the next pull. On shutdown the
current batch is still read to its end (within `batch_max_wait`), what is left queued is nak'd for
immediate redelivery to another instance or the next release, and in-flight handlers get 30 s;
only handlers still running then are abandoned to `ack_wait`.

- Reading never waits on permits: the server would count a connection nobody reads as slow, and a message in the socket is
  one shutdown can't nak.
- A batch is finite, so once it ends nothing more arrives for it and the queue is everything this
  instance holds.
- Queued messages are nak'd rather than handled locally: shutdown doesn't wait on a backlog behind
  busy handlers, and in a rolling release a running instance takes them over at once.
- Continuous pull was rejected: a pull can't be cancelled without stranding what is on the way, so shutdown
  needs one that ends.
- Sizing each pull to free permits was rejected: with fast handlers it pulls a few messages per
  round trip (~6x slower).

### `max_ack_pending` is unlimited

Both consumers set `max_ack_pending = -1`: the framework already bounds in-flight messages (one
batch plus permits for `Consumer`, one batch for `BatchConsumer`), and the server default (1000) silently capped a
`BatchConsumer` batch at 1000 and made it wait out `batch_max_wait` under backlog. Consumers are
created with create-or-update, so an existing durable picks this up on restart.

### Raw messages are freed before the handler runs

A slow handler, e.g. a ClickHouse insert, holds only the decoded messages and the ack subjects, not the json next to them.

The ref ids and clients of the action of a batch are the distinct ones of its messages, messages without them are skipped.

### An existing consumer keeps its start position

A new consumer starts with new messages. The server rejects another start position or ack policy for an existing one, so
it is read first and sent as it is.

A durable created with ack policy `all`, as `BatchConsumer` once did, can't be updated, an ERROR every 5 s; recreate it once with the app
stopped: read `ack_floor.stream_seq` of its info, delete it, create it with ack policy `explicit` and the start sequence
`stream_seq + 1`.

### A long lag is a warning

Lag is the age of a message when its handler starts, from the server-side publish time (the first
message of a batch for `BatchConsumer`), recorded as `nats_consumer_lag`. Over 30 s the action is a
WARN `NATS_LONG_CONSUMER_LAG`: the consumer is falling behind, and the alert is in the action of the app
that is behind, so it routes by app like any other warning. The threshold is a const
(`LONG_CONSUMER_LAG_THRESHOLD`), it moves to the consumer config once an app needs its own.

- Rejected: watching `num_pending` of every consumer from the server monitor (`/jsz?consumers=true`,
  once in `log_processor_rs`). A count needs a threshold per consumer, time does not.
- Not covered: a consumer that stopped consuming handles no message, so it warns of nothing.

### A payload is decoded to text once

The lossy utf-8 view that the message log line prints is the one `from_json` parses, so
a valid payload is scanned once and borrowed, never copied.
