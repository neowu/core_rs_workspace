# ClickHouse: survive a server restart

Plan (2026-12-30), not started, except the connect timeout of `HttpClient`, which is done, see
[`spec/http_client.md`](../../spec/http_client.md).

## Goal

A restart of the single ClickHouse server, e.g. an upgrade, loses no batch of the log processors and stores none twice.
Today `framework_clickhouse` has no retry: an insert that fails drops its batch, and `init_clickhouse` fails the start
of the app.

## What the server does on shutdown

Measured on 26.8.15 in a container: 8 threads inserting 4,000 rows over 2 partitions each, `SIGTERM`, start again. The
client was a python script, not `framework_clickhouse`. The code is of ClickHouse master, `programs/server/Server.cpp`.

1. It closes the listening sockets, a new connection is refused. Once the container is gone its ip doesn't answer at
   all, a connect times out. The ip changed with the restart.
2. It cancels running queries, unless `shutdown_wait_unfinished_queries` is set (off by default). They fail in about 1s
   with `500 QUERY_WAS_CANCELLED`.
3. It waits for open connections, up to `shutdown_wait_unfinished` (120s in master), then exits.

**`QUERY_WAS_CANCELLED` doesn't mean not stored.** Of 5 cancelled inserts, one stored 0 rows, three stored 2,000 (one
partition of two) and one all 4,000. A part per partition is committed on its own, an insert over two is not atomic.

**An idle keep-alive connection isn't closed**, on 26.8 it stayed until `keep_alive_timeout` (30s) and held the shutdown
for as long. Master has a stop callback for it. From the code, not tested: a request sent on such a connection during
the shutdown may be closed without a response, so its outcome is unknown to the client.

## Which failure can be retried

| failure | `select` | `insert` | `execute` |
|---|---|---|---|
| not sent: dns, connect, tls | yes | yes | yes |
| sent, no response or `QUERY_WAS_CANCELLED` | yes | only with deduplication | no |
| any other error of the server | no | no | no |

`execute` runs ddl and the archive to GCS, nothing protects those from running twice.

## Deduplication makes an insert idempotent

- One `insert_deduplication_token` per call of `insert()`, a random id, the same for every attempt of the call. Two calls
  with equal rows have different tokens, so both are stored.
- A plain `MergeTree` ignores the token by default, the table needs `non_replicated_deduplication_window > 0`.
  `ALTER TABLE .. MODIFY SETTING` works on an existing table.
- The token is tracked per partition, so a retry stores only the partition that is missing.

Tested: 237 failed batches and 100 that had succeeded were sent again after the restart, the table had exactly the
expected 13,532,000 rows. Without the setting, the same insert sent twice is stored twice.

Limits:

- the window is a number of blocks per table: a retry later than that many inserts is a duplicate. One insert is a block
  per partition; at a batch every 3s, 1000 is at least 25 minutes for one instance.
- the log of tokens is not fsynced, a power loss can lose it
  ([ClickHouse#111577](https://github.com/ClickHouse/ClickHouse/issues/111577)); a clean stop doesn't.

## Changes

1. **`HttpClient`: tell the caller whether the request was sent.** `SendError::sent` has it, but it is dropped when
   `execute` returns, e.g. an error code of its own for a failed connect.
2. **`ClickHouse`: one retry loop**, by the table above, every 1s up to a total of about 60s. The body is `Bytes`, an
   attempt doesn't copy it.
3. **Inserts opt in per table**, e.g. an attribute next to `#[table]`, since the setting is on the table: retrying into
   one without it would duplicate silently.
4. **log_processor, log_processor_rs**: `non_replicated_deduplication_window = 1000` in the `CREATE TABLE` of each table,
   and an `ALTER TABLE` at startup, `IF NOT EXISTS` skips the ones that exist.
5. **Server**: `keep_alive_timeout` of about 5s, so an idle connection doesn't hold the shutdown up to the 30s grace
   period of a pod. It has to stay above `pool_idle_timeout` of the client, 2s.
6. **Spec**: `clickhouse.md` says "No retry", `log_processor_rs.md` 5.3 explains the drop with "no dedup key".

Rejected: `RetryConfig` of `HttpClient` alone. It retries a `503` for any method, and ClickHouse also returns that for
errors in the middle of a query (`SOCKET_TIMEOUT`, `CANNOT_OPEN_FILE`), so an `execute` could run twice. It also counts
attempts, a restart needs a total time.

## To decide

- Total time. The handler waits meanwhile and messages stay in nats / kafka, which is the point, but alerts run after the
  insert, so they are late by as much. Alert first, or at the same time?
- Shutdown of the app during an outage: a handler that is retrying holds it past the grace period, so the retry has to
  stop on shutdown, which drops the batch.
- Kafka: the broker removes a consumer that doesn't poll within `max.poll.interval.ms`, 5 minutes by default in java. Not
  checked for the client used here; the total has to stay well below it.
