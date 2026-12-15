# Iggy research

Status: **on hold, not adopted** (2026-12-15, SDK 0.12.0 / server 0.10.0); NATS JetStream stays the choice. The
October blockers are gone (a connection now carries many requests at once, polls are long polls), but iggy is not
better than NATS for this framework's workload. `framework_iggy` is kept as an experimental crate on branch
`feature/iggy_research`, passing its e2e tests, to revisit later.

## Conclusion

- **Resources:** iggy uses more. About 1% CPU idle against 0.15%, 150 MB against 100 MB after the benchmark, about
  160 extra client crates against 70, and N / 64 connections against 1.
- **Speed without bulk:** NATS is faster. A single acked send is 1.5x faster, concurrent acked sends are 8x faster,
  and single message latency is the same.
- **Speed with bulk:** iggy is faster, 2.5-3x on batched publish and on a topic produced and consumed at once.
  Batched consume is the exception: NATS with one ack per batch is 2.5x faster.
- **Network model:** caught up with NATS, not ahead. Still one poll per topic, no consumer over many topics.
- **What iggy has that NATS lacks:** per-key ordering across a consumer group, and the bulk throughput above.
- **What rules it out today:** no data migration and no rolling upgrade before 1.0, and an API that still breaks
  between minor releases.

Revisit when: iggy reaches 1.0 (upgrades keep data), or the workload turns into a few very high-volume topics with
strict per-key ordering. Check first whether the SDK has feature flags, a batched send that waits for the ack, and
a poll over many topics.

Code: `lib/framework_iggy`, `test/iggy_test`, `docker/iggy`, `benchmark/queue_test` · spec:
[`spec/iggy.md`](../../spec/iggy.md) · compare: [`spec/kafka.md`](../../spec/kafka.md),
[`spec/nats.md`](../../spec/nats.md) · the October version (SDK 0.11) is commit `d132169`.

## What changed since October (SDK 0.11 / server 0.9)

| October blocker | Now |
|---|---|
| One request in flight per connection | Requests carry an id; a writer and a reader task own the socket (`links/mux.rs`), up to 256 requests in flight per connection |
| No long poll, an idle topic cost a request per `poll_interval` | Deferred poll: `PollOptions::wait(max_wait)`, the server parks the request until `min_count` messages, `max_bytes` or the wait (server cap 30 s) |
| A connection per topic | Topics share a connection; a client parks at most 64 polls, so one connection per 64 topics |
| A poll reply that never arrived hung shutdown | Not seen in these runs; `shutdown()` cancels the parked poll (command 108) and leaves the group, 22 consumers in about 10 ms |

Still true:

- A poll and a consumer group membership are per topic. One request can fetch many partitions of a topic, not many
  topics. So it stays one `IggyConsumer` and one poll loop per topic.
- Many fine-grained topics cost one parked request each. 200 topics need 4 connections per app instance, not 1 as
  in NATS, and not 200 as before.

## Network model compared

| | Iggy 0.10 | NATS JetStream |
|---|---|---|
| Connections for N topics | N / 64, rounded up | 1 |
| Idle topic | one parked poll, renewed every `max_wait` | one pull with `expires`, or one consumer over many subjects |
| One consumer over many topics | no | yes (`filter_subjects`, wildcards) |
| Per-key ordering in a group | yes, a partition has one owner | no, needs partitioned subjects or `max_ack_pending = 1` |
| Ack | offset commit per partition | per message, or `AckPolicy::All` with one active instance |
| Concurrent single sends | one request in flight per partition | all pipelined |
| Shutdown | leave group, partitions reassigned at once | stop pulling, nak what is queued |

The natural iggy shape is the one in `framework_iggy`: a task per topic that waits on a parked poll, takes what is
ready, handles it, commits. A busy topic cannot hold back a quiet one, because each has its own request and its
own task; they only share `max_concurrency`.

## Rough benchmark

`cargo run --release -p queue_test -- iggy|nats` (set `WARM_UP=2000` for iggy). Each phase sends for 500 ms, 200
byte payloads, one connection, both servers in Apple Container on this laptop. Rough numbers from single runs;
read the ratios, not the digits. Iggy had 2 CPUs / 1 GB, NATS 1 CPU / 512 MB (as their start scripts set), and
neither fsyncs per message in its default.

| Phase | Iggy | NATS JetStream |
|---|---|---|
| Publish single, 1 in flight | 9.7k/s (0.10 ms) | 15k/s (0.07 ms) |
| Publish single, 64 in flight, acked | 28-32k/s (4 partitions) | 250k/s |
| Publish single, 64 in flight, SDK background producer (no ack) | 330-380k/s | n/a |
| Publish bulk of 100, 1 in flight | 800k/s | 300k/s |
| Consume backlog | 340k/s, commit per batch | 410k/s ack per message, 850-950k/s ack per batch |
| Single message end to end, idle topic | p50 0.35 ms, p99 0.6 ms | p50 0.29 ms, p99 0.5 ms |
| 20 light topics while 1 heavy topic runs | p50 0.15 ms, p99 0.5 ms, max 1.2 ms | p50 0.33 ms, p99 2-4 ms, max 4-7 ms |
| Heavy topic during that, produced and consumed | 680-740k/s | 205k/s |
| Shut down 22 consumers | 10-30 ms | 0.1 ms (nothing to leave) |

What it says:

- Responsiveness is equal. A single message is handled within a fraction of a millisecond on both, and iggy's
  light topics were not pushed back by the heavy one.
- Bulk is iggy's strength: 2.5x NATS on batched publish, 3x on a topic produced and consumed at once.
- Concurrent single sends are iggy's weak spot: 8x slower than NATS, see below.

### Findings from the runs

- **`nodelay=true` is required.** The SDK leaves Nagle on by default. With polls parked on the connection, single
  messages took 35-40 ms end to end and the heavy topic dropped to 20k/s. With `?nodelay=true` in the connection
  string both are gone. All numbers above are with it.
- **One send in flight per partition.** The SDK queues mutations per partition (`session_owner/lanes.rs`), so 64
  concurrent `send_messages` calls to a topic run at 1 / round trip per partition: 15k/s with 1 partition, 30k/s
  with 4. The SDK's `background` producer batches (1 ms linger) and reaches 350k/s, but its `send` returns once
  the message is queued and a failed write only reaches an error callback. There is no batched send that waits
  for the ack, which is what the kafka `Producer::send` contract is. The framework would have to coalesce sends
  itself: while a request for a partition is in flight, collect the next sends into one batch and wake every
  caller with its result.
- **A new group member reads after up to 1 s.** The SDK refreshes its assignment every second, so the first
  message after `init` waits for that. Startup only; the e2e tests take 1.1 s each because of it.

Not tested: more than 64 topics (the second connection path), two instances of one group (rebalance), server
restart and reconnect, a soak run, the October "reply never arrives" case under load, and durability
(`persisted` topics, which wait for local storage).

## Client review (SDK 0.12.0)

### Architecture

- Three crates: `iggy` (53k lines), `iggy_common` (39k), `iggy_binary_protocol` (32k). async-nats is 29k. Much of
  the size is cluster support: routing to the partition primary, replica links, VSR sessions, failover.
- Layers are clear: `links` (TCP / QUIC / WebSocket, the mux), `driver` (one deadline per call across lookups,
  attempts and pauses), `session_owner` (lanes, exactly-once replay), `clients` (reader, consumer, producer).
- Careful about failure. A send or commit whose outcome is unknown is an explicit `OperationUncertain`, kept in
  its lane until `resolve_operation` or `abandon_operation`; a retry never applies a request twice. A commit
  carries the partition incarnation and owner and is refused after a recreation or a move. Dropped futures never
  leave a half-written frame. This is more rigorous than most queue clients, including async-nats.
- The price is surface: lanes, uncertain outcomes and `LaneBlocked` are concepts the application or framework must
  handle. A blocked lane stops sends to that partition until someone resolves it.
- Code reads well: module docs state the invariant, comments say why, `warnings = "deny"`, 8 `unsafe` in 124k
  lines, large inline test suites including a fake cluster and scripted servers.

### Dependencies

- `framework_iggy` resolves to 259 crates, `framework_nats` 169, `framework_kafka` 123, `framework` 96. Iggy adds
  about 160 of its own, NATS about 70.
- No feature flags. A TCP-only app still compiles QUIC (`quinn`), HTTP (`reqwest` with middleware, retry and
  tracing), WebSocket (`tungstenite`), encryption (`aes-gcm`, `blake3`), and through `iggy_common` also `clap`,
  `comfy-table`, `chrono`, `rust_decimal`.
- Needs Rust 1.95, edition 2024. Uses `tracing` for its logs.

### Server

- Thread per core on `io_uring`: needs Linux 5.19+, `seccomp=unconfined` (or a custom profile) and unlimited
  `memlock` in Docker. Apple Container needed no seccomp flag.
- Shards pin cores and poll: about 1% CPU idle against 0.15% for NATS. Memory after the benchmark was 150 MB
  against 100 MB. The memory pool budget defaults to 4 GiB (512 MiB is the minimum, set in the start script).
- Single binary, env-var config, no JVM. Comparable to NATS to operate, far lighter than Kafka.

## Risks for long term use

- **Pre-1.0 and moving fast.** 0.11 to 0.12 changed the poll API, the consumer builder and the wire protocol;
  server 0.10 refuses 0.9 clients. Edge releases land every few days, 50-100 commits a week.
- **No data migration until 1.0.** The 0.10 release notes say an upgrade starts from a fresh data directory and
  rolling upgrades do not work. Every server upgrade today means draining or losing the queues.
- **Young code on the critical path.** The multiplexed link, deferred polling and the reader are weeks old.
- **Topic model.** It rewards few topics with many partitions. Many small topics work now, at one parked poll each.
- In its favour: Apache project, 208 contributors, an active core team, a clear design, Kafka gateway, VSR
  clustering, and tiered storage on the roadmap.

## If revisited

- Re-run `queue_test` and the e2e tests against the new server and SDK; expect API changes.
- Add a coalescing producer to `framework_iggy` if the SDK still sends one request per partition at a time.
- Cover the untested cases above, and add `api()` to the consumer as in kafka.
