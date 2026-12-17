# Kafka e2e test

Start `kafka`, then run `cargo test -p kafka_test`. Code: [`test/kafka_test`](../../test/kafka_test).
Kafka has no service API, so only messaging is covered.

- Topic names and consumer groups get a per-run suffix, so each run starts clean without leftover
  messages or stale group members. Topics are auto created by the first send.
- Messages are produced before the consumer starts, and the consumer uses
  `auto_offset_reset = "earliest"` to read them. Subscribing to topics that do not exist yet is
  avoided, since the consumer only picks them up on a later metadata refresh.
- Single message: `add_handler` on two topics with different payload types, one keyed and one
  unkeyed message; assert key and payload. An invalid message is sent too and must
  not reach the handler.
- Bulk message: `add_bulk_handler` receives 10 keyed messages; assert each key matches its payload.
- Concurrency: `max_concurrency = 1`, one `add_handler` topic with 5 distinct keys and one
  `add_bulk_handler` topic, handlers sleep 20ms; assert at most 1 handler (single or bulk) was in
  flight.
- Commit: a consumer handles 3 messages and shuts down; a second consumer in the same group gets 2
  new messages and handles only those, so the first one's offsets were committed before it closed.
- Each test waits on a semaphore released by handlers, then cancels shutdown and joins.
- A batch is handled once `poll_max_wait_time` has passed, so `config()` sets it to 100 ms; what is left of a
  test (about 1 s) is topic creation and joining the group. The commit test keeps 1 s: after a member that
  left within a second of joining, the next member of the group waits a heartbeat interval (5 s) for its
  partitions.
