# Simplifying framework_nats

Reviewed the working tree, including the new socket client, against the [NATS design](../spec/nats.md),
[consumer and producer tests](../spec/test/nats.md) and [log processor](../app/log_processor_rs/src/main.rs#L77-L110).

**Start with producer shutdown and handler registration.** A reconnect can push shutdown past ten seconds,
and a duplicate registration can make `/_sys/api` advertise the wrong payload type. Both fixes remove state.
Fix the appender tests before changing connection handling.

## 1. Give the whole producer drain one timeout

[Delivery::start and retry](../lib/framework_nats/src/producer/delivery.rs#L70-L168) check shutdown in the same
loop that awaits a reconnect. Once the timer branch wins, the loop cannot observe cancellation until
[Client::connect](../lib/framework_nats/src/client.rs#L57-L75) finishes trying up to two seconds per server.
Only then can the ten-second clock start. Once running, it is checked only on retry ticks. Meanwhile
[System::shutdown](../lib/framework/src/system.rs#L190-L195) waits for the daemon.

Extract the existing receive, ack and retry loop into `run(&mut self)`. Remove its stop branch and optional
deadline. A normal tick expires individual messages with `give_up(false)`. Put shutdown around the loop.

```rust
if stop.run_until_cancelled(self.run()).await.is_none() {
    self.receiver.close();
    if tokio::time::timeout(SHUTDOWN_TIMEOUT, self.run()).await.is_err() {
        self.give_up(true);
    }
}
```

The receiver, link and unacked map stay on `Delivery`. Every received batch moves into the map before the
next await. Cancelling a pending connect therefore leaves the messages and their original expiry times intact.
Closing the receiver still allows the second run to consume queued messages. Printing lost payloads takes
additional time after the network deadline.

**Verified in a temporary copy.** I listed the same silent loopback listener three times, queued one message
and cancelled on the first accept, before `INFO`. The original task was still running at 12 seconds. The version above
logged the lost message and returned in 10.003 seconds. Keep this case alongside the existing
[successful drain through a reconnect](../test/nats_test/tests/producer_test.rs#L25-L57).

## 2. Keep one registration per subject

[Consumer::add_handler](../lib/framework_nats/src/consumer/single.rs#L58-L125) appends to `types` and overwrites
`handlers[name]`. [ApiDefinition::add_consumer](../lib/framework/src/api.rs#L66-L74) keeps the first type it sees.
Registering `ActionMessage` and then `MetricsMessage` on the same name left `ActionMessage` in the API in a local
check. The installed handler decodes `MetricsMessage`. A sender following the API can have its messages rejected
and acked.

Store `(TypeRefFn, SubjectHandler<S>)` together in the map. Derive the filter list from its keys and the API
snapshot from its entries. This preserves the public `api()` closure's `'static` lifetime. Reject duplicate names
within one consumer at registration, or keep the last pair if replacement is intentional. Separate consumers
can still share a topic. Add a duplicate-name case to the existing [two-type test](../test/nats_test/tests/single_message_test.rs#L45-L55).

## 3. Make the test server answer the operation being tested

The original unit run completed 25 of 26 tests. Two appender tests need attention.

- [publish_replaces_broken_connection](../lib/framework_nats/src/appender.rs#L215-L235) stalled again in an
  isolated eight-second run. After a broken pipe the appender queued the second publish for retry and the
  other half of `join!` kept waiting in `accept`. Use `stream.shutdown().await` on the peer's write half and
  keep its read half alive to exercise a clean EOF. Bound the join. Test a reset separately if needed, allowing
  the scheduled retry.
- [messages_wait_for_the_server](../lib/framework_nats/src/appender.rs#L178-L203) passed in 10.01 seconds
  while reporting a flush timeout. The peer sends the second `PONG` immediately after login. The next publish can
  [consume it early](../lib/framework_nats/src/connection.rs#L122-L134). The queue is already empty by the
  time flush fails, and `Appender::flush` only logs the error. Wait for the final `PING` after both publishes,
  then send `PONG`. Assert the result of `drain()` directly under a short timeout.

Both adjustments passed locally. Share a small test helper for accepting a connection and answering the
login ping across the appender, link, puller, acker and delivery tests. Leave later replies under each test's
control. In particular, [the ack retry test](../lib/framework_nats/src/consumer/acker.rs#L126-L151) should
read the first ack write before disconnecting so it proves a resend really happened.

## 4. Simplify the single-consumer loop without delaying dispatch

In [Consumer::start](../lib/framework_nats/src/consumer/single.rs#L137-L193), `result`, `pulling` and `error`
represent one pull. Use a local async block returning `Result<(), Exception>`. Start with `puller.pull().await?`,
keep the select between reads and permits, and finish on `Ok(None)` or an error. Keep the queue outside the
block and drain it on either outcome. This preserves messages received before a failed pull.

The missing-handler branch spawns one task per message outside the semaphore. With no handlers the
[empty filter matches the whole stream](../lib/framework_nats/src/jetstream.rs#L128-L145), so a slow ack
connection can accumulate tasks across pulls. Reject an empty handler map before creating the durable.
For unexpected subjects collect only their reply strings and send one delayed `nak` per pull, including
partial pulls. Await it before the next pull, keeping the link alive. This adds up to one pull's duration
before requesting redelivery and bounds the backlog. Keep shutdown's immediate NAK separate.

The retry sleeps in [single](../lib/framework_nats/src/consumer/single.rs#L182-L185) and
[batch](../lib/framework_nats/src/consumer/batch.rs#L120-L123) can drop `keep_alive`. A failed
[pull](../lib/framework_nats/src/consumer/puller.rs#L64-L83) has already discarded the connection.
Keep the cancellation token around the sleep.

## Small independent changes

- **Own the [client URL](../lib/framework_nats/src/client.rs#L27-L54).** Store a `String` in the existing
  `Arc<Servers>` and return `&str`. Every use formats it immediately. This removes the permanent allocation
  from `leak()` for each new client.
- **Reuse [JetStream setup replies](../lib/framework_nats/src/jetstream.rs#L113-L194).** Return the existing
  `Bytes` in the inner success case. This removes `to_vec()` even for replies discarded after creation. On
  stream update match `Err(error)` directly in the `let … else`. Keep the server error codes to distinguish
  a missing stream from a missing consumer.
- **Encode [producer headers](../lib/framework_nats/src/producer/delivery.rs#L186-L206) once when queueing.**
  Use the encoded length for both [size checks](../lib/framework_nats/src/connection.rs#L187-L197) and pass
  the same bytes to the [writer](../lib/framework_nats/src/protocol/writer.rs#L41-L59) on retries. This
  removes the duplicate wire-size formula and repeated header vectors. Account for retained bytes in the
  queue budget and measure memory before adopting. Test exactly at the server limit and one byte over.

## Keep these boundaries

- Keep separate producer and log appender queues. The producer retries until a stream ack or expiry. The appender can
  discard a message after writing it and must keep console errors visible during an outage.
- Keep the pull and ack connections separate. A flush can consume messages while waiting for its pong.
  Keep counting outstanding deliveries even after a pull status arrives. The
  [out-of-order status test](../lib/framework_nats/src/consumer/puller.rs#L200-L217) demonstrates why.
- Keep separate single and batch dispatch. Single handlers need permits and shutdown NAKs. The log processor
  uses sequential batches with acks disabled. A common loop would have to encode both lifecycles.

## Verification scope

Ran `cargo test --locked -p framework_nats --lib` and isolated the stalled test with `--nocapture`.
In a temporary copy, all 26 unit tests plus two review checks passed with the appender fixture changes
and the producer prototype. The registration check reproduced the existing mismatch. No live JetStream
tests or throughput benchmarks were run. The workspace implementation and specs are unchanged.
