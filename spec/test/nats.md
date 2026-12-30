# NATS e2e test

Start `nats`, then run `cargo test -p nats_test`. Code: [`test/nats_test`](../../test/nats_test).

- Setup creates or updates the JetStream stream `nats_test_stream` (subjects `nats_test.>`) and
  recreates a durable pull consumer per test with `DeliverPolicy::New`, created before the consumer
  starts so no new message is missed, and recreated so a rerun inherits no unacked messages.
- Single message: `Consumer` with handlers on two subjects with different payload types,
  assert payload. An invalid message is sent too and must
  not reach the handler.
- Batch message: `BatchConsumer` receives 10 messages.
- Batch ack: a handler holds a batch of 5 while a second instance on the same durable handles 5 later messages; the
  first 5 must still be ack pending, and none once the handler ends.
- Batch without ack: a handler holds a batch of 5, none is ack pending meanwhile, and the next message is handled once it
  ends.
- Saturated consumer: two permits held by handlers past the end of the batch (300 ms, `batch_max_wait`
  100 ms); once released, all 10 messages must be handled.
- Consumer drain: 10 messages stored before the consumer starts, so one pull takes them all, one permit
  held. After cancel a second consumer on the same durable (another instance, the next release) starts a
  handler while the first is still busy, which only a nak of the queued messages allows; once released
  every message is handled and none is left ack pending. Waits on consumer info and handler signals, no sleep.
- Batch backlog: 2500 messages stored before a `BatchConsumer` with batch size 2000 starts; batches
  must be 2000 then 500 (not cut at the server default `max_ack_pending` of 1000).
- Producer: 5000 messages through a proxy that closes the connection once while they wait for acks; once stopped, the
  stream has each one once. A message that is too large, or sent once stopped, is an error of `send`.
- Producer shutdown: with fake servers that accept and never send their info, a stopped producer gives up after its
  10s shutdown timeout, not later for several servers.
- Consumer tests wait on a semaphore released by handlers, then cancel shutdown and join.
- A consumer stops at the end of its current pull, so tests set `batch_max_wait` to 100 ms (300 ms for the
  backlog, whose last batch waits it out); the suite runs in about 1.5 s, plus the 10 s of producer shutdown.
- `setup(durable)` connects, creates the stream and recreates the consumer; `TestMessage` is
  shared, the state of a test is what its handlers need (a `Semaphore`), in an `Arc`.

The NATS contract is specified in [nats.md](../nats.md).
