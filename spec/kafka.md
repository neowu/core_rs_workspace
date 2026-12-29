# Kafka design

Code: [`framework_kafka/src/consumer.rs`](../lib/framework_kafka/src/consumer.rs),
[`framework_kafka/src/producer.rs`](../lib/framework_kafka/src/producer.rs) · siblings:
[`nats.md`](nats.md), [`test/kafka.md`](test/kafka.md)

## Client

[`confluent-kafka`](https://github.com/confluentinc/kafka-clients/tree/master/rust), Confluent's Rust
translation of the Java client, built without TLS: no C library, cmake or system package is needed,
and the client runs as tasks on the app's tokio runtime. It replaced `rdkafka` (librdkafka) for
that. Constraints accepted with it:

- consumer groups use the KIP-848 protocol only (`group.protocol = consumer`), so brokers must be
  Kafka 4.0+;
- SASL is `PLAIN` only; TLS needs the crate's `rustls` feature, which is off.

## Producer

`send` returns after the broker acknowledged the record. Failure has two separate 5s budgets, so a
send can take up to 10s to fail: `max.block.ms` bounds the wait for topic metadata (broker down),
then `delivery.timeout.ms` starts when the record enters a batch. They are not folded into one
deadline: cutting the ack wait short would leave an enqueued record's delivery unknown. Records are
zstd compressed; key and payload are written into the batch as byte slices, without a serializer copy.

## Consumer

`MessageConsumer` starts by `SystemKafkaExt::start_kafka_consumer(consumer, state)`, which adds its metrics and
lists the topics of its handlers in `GET /_sys/api`, see [`api_definition.md`](api_definition.md). Message types must implement `ApiType` and `Validator`, see [`validate.md`](validate.md#api-request-and-message).

A topic with two handlers in the app panics at startup, see [`api_definition.md`](api_definition.md).

Consumer startup takes `Arc<S>`. Single-message handlers take `(&S, Message<M>)` and bulk handlers take
`(&S, Vec<Message<M>>)`. Each spawned task owns a state handle. A key group borrows that handle for all its records.

- Poll a batch until `poll_max_records`, `poll_max_wait_time`, or shutdown; group by topic, run each
  topic's handler in its own task, wait for all, then commit the consumed offsets (at-least-once).
  One `poll` returns up to `poll_max_records` (`max.poll.records`) of what is already fetched, and
  polls are repeated until the limit is reached, so a batch holds less than twice the limit. Both
  must be greater than 0, asserted at construction: a zero wait would spin the loop without polling.
- Offsets are committed manually (`enable.auto.commit = false`), only after the whole batch is
  handled. Messages already polled when a poll error or shutdown occurs are still handled and
  committed; after a poll error the loop backs off 5s. The commit is sent without waiting for the
  broker; a commit the broker rejects is reported by a commit callback (the client's own report
  goes to the `log` crate, compiled out in release). On shutdown the consumer is closed, which
  waits for the last commit, runs its callback, and leaves the group, so partitions are reassigned
  at once.
- Handler errors, including undecodable and invalid (`Validator`) messages, are logged in the message action and are not
  retried: the batch is still committed. A panicking handler is logged too; it does not cancel the
  other key groups or topics of the batch.
- `add_handler`: messages with the same key are handled sequentially in partition order; each key
  group (and each unkeyed message) runs in its own task. `add_bulk_handler`: one call per topic per
  batch; its action's ref ids / clients are the distinct `ref_id` / `client` headers of the
  messages that carry them. The raw records are freed before the handler runs, so a slow handler holds
  only the decoded messages.

## Design decisions

### Shutdown drops the pending poll

`poll` is cancel safe: a dropped poll returns no record and leaves the positions where they were,
so batch collection is a plain `select!` over the poll and the shutdown signal, without `wakeup`.

### `max_concurrency` bounds every handler task

Same meaning as nats `ConsumerConfig::max_concurrency`, but unlike nats one kafka consumer serves
both single and bulk topics, so one semaphore per consumer (default 100) is shared by all of them:
each `add_handler` key group holds one permit, and each `add_bulk_handler` call holds one permit, as
it occupies one task for the whole batch.

- Key groups: the permit is acquired *before* spawning the group task and held until the group
  finishes, so a 5,000 record batch never creates more than `max_concurrency` concurrent handlers
  (hitting ES / DB) or tasks.
- Bulk: the permit is acquired before `log::action` is built, so the queue wait is not counted in
  the action's `elapsed`.

### A long lag is a warning

Same as nats: lag is the age of a message when its handler starts, from the record timestamp (the
oldest of the batch for a bulk handler), recorded as `kafka_consumer_lag`; over 30 s
(`LONG_CONSUMER_LAG_THRESHOLD`, a const) the action is a WARN `KAFKA_LONG_CONSUMER_LAG`. Only `CreateTime`
records carry a lag, which is the producer's clock: the threshold has to stay well above the clock skew.

### A payload is decoded to text once

Same as nats: the lossy utf-8 view that the message log line prints is the one `from_json` parses,
so a valid payload is borrowed from the fetched record, never copied again.
