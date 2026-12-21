# Metrics design

Code: [`lib/framework/src/metrics/collector.rs`](../lib/framework/src/metrics/collector.rs),
[`metrics/counter.rs`](../lib/framework/src/metrics/counter.rs),
[`runtime/cgroup.rs`](../lib/framework/src/runtime/cgroup.rs) · siblings:
[`action_log.md`](action_log.md)

`MetricsCollector` emits one metrics record every 5s to the appender, for every app that calls
`System::run`. Framework stats plus each registered collector's stats go into the same record.

Stats are registered by `System::add_metrics`, in either phase. Whoever owns a stat defines it: the crate
exposes a `metrics()` closure per instance and decides the key, the app adds it. `System` knows no stat of a feature crate, so kafka, nats or a db pool can each fit their own
shape. Only the executor (`active_tasks`) is added for the app.

| what | added by | key | scope |
|---|---|---|---|
| executor | `System::init` | `active_tasks` | process |
| http server | `start_http_server`, or `add_metrics(http_server.metrics())` | `active_http_requests`, `active_sse_streams` | per server, so the sys server stays out |
| kafka `MessageConsumer` | `start_kafka_consumer` | `active_message_handlers` | per consumer, summed |
| nats `Consumer` / `BatchConsumer` | `start_nats_consumer` / `start_nats_batch_consumer` | `active_message_handlers` | per consumer, summed |
| postgres `Database` | `add_metrics(db.metrics())` | `active_db_conns` | per pool |
| valkey `Valkey` | `add_metrics(valkey.metrics())` | `active_valkey_conns` | per pool |

`Metrics::add_stat` is additive: instances that report the same key are summed into one stat of the record,
e.g. the consumers of an app, or two db pools. So every stat is counted per instance, no crate keeps a
process-wide static or guards against being added twice, and a record never repeats a key. A summed
`Counter::max()` is the sum of each instance's peak in the 5s window, an upper bound of the combined peak as
the peaks may not coincide.

The api definition of a feature crate is added the same way, by `add_api`, see
[`api_definition.md`](api_definition.md). Rejected: `System` adding `active_message_handlers` itself
from framework statics the consumers count into. It fixed the key and the process-wide scope for every
transport, and each new feature crate stat would need a counter in `framework`.

The collector daemon starts at `run`, not `start_logger`, so it owns the complete list: a consumer or
service is often built after `start_logger`, e.g. it needs a connected client. An app that ends with
`shutdown` instead, e.g. a script, emits no metrics.

Keys are `&'static str`, added through `Metrics::add_stat` / `add_info`. `MetricsMessage` holds
them as `Cow<'static, str>`, as `ActionMessage` does. So the source app allocates nothing for keys,
app or host, and only the log processor, running on another host, owns them after deserializing.

## Values cover the whole window, not one sample

A 5s sample misses short spikes, so every stat is either a delta of a cumulative counter over the
window, or a peak tracked since the last collect (`Counter::max()`, reported as `active_*`).
Instantaneous gauges such as tokio's `global_queue_depth` are left out for that reason.

`active_http_requests` is the peak number of concurrent HTTP handlers, including middleware,
and excludes health checks. A request leaves the count when its response is returned, before
response body transmission finishes. Open connections and streaming downloads/SSE are not counted;
see [`http_server.md`](http_server.md). Open SSE streams are counted separately as `active_sse_streams`.

## `GET /_sys/stats` shows the latest record

Served by `system::diagnostic::routes()` on the sys http server, see [`http_server.md`](http_server.md).
Plain text, the record's `date` then one `key=value` per stat, so up to 5s old; no `info`, no error.

```
date=2026-11-30T08:00:05.123Z
container_cpu_usage=3
active_http_requests=2
```

It does not read the stats itself: reading resets the window (cpu time delta, `Counter::max()`), so a
request would take the peak out of the next record, and a value over a few milliseconds says nothing.
The collector copies each record's stats into a static behind a mutex, locked once per record and
once per request, into a reused buffer with borrowed keys, so nothing is allocated and counters and
request handling pay nothing. Until the first record it says so.
Live cpu, memory, network and runtime readings are `GET /_sys/runtime`: [`runtime.md`](runtime.md).

## Framework stats

| key | source | meaning |
|---|---|---|
| `container_cpu_usage`, `process_cpu_usage` | cgroup `cpu.stat` / `/proc/self/stat` delta | percent of the cpu quota (of the node's cpus without a quota) |
| `runtime_busy_usage` | tokio `worker_total_busy_duration` delta | percent of worker capacity (workers × window) spent polling |
| `container_mem_max`, `container_mem_used`, `process_vm_rss` | cgroup memory files, `/proc/self/statm` | bytes, working set excludes inactive file cache |

cgroup v2 only; a stat whose files are missing is skipped, so on a cgroup v1 host the container stats
are absent. v1 is not read: apps deploy to GKE, whose nodes are cgroup v2.

Without a cpu quota (no `limits.cpu`) 100% is the whole node, as `container_mem_max` is the node's
memory without a limit. Pods sharing a node split it by their requests, so a busy pod can read well
under 100% and never raise `HIGH_CPU_USAGE`; `cpu.pressure` of `GET /_sys/runtime` tells whether it
waited for cpu.

## Telling whether the runtime is a bottleneck

Tasks waiting for a worker has three causes, each covered by one signal:

- one action blocks a worker → that action's `max_poll_elapsed`, see
  [`action_log.md`](action_log.md);
- the container is out of cpu quota → `container_cpu_usage` near 100%;
- every worker is busy with many short polls → `runtime_busy_usage` near 100%.

`runtime_busy_usage` measures the runtime rather than the container: `container_cpu_usage` is relative
to the quota, not the worker count, and includes non tokio threads. A worker
publishes busy time only when it parks or runs maintenance, so one long poll is counted in the window
it ends in, and that window can read over 100%.

No cfs throttling stats (`nr_throttled` / `throttled_usec`): apps keep tokio's default worker count,
`available_parallelism()`, which already honours the cgroup quota, so the runtime alone cannot
outrun the quota and throttling shows up as `container_cpu_usage` near 100%. The blind spot is
sub-period bursts from non tokio threads throttled under a moderate 5s average; the
symptom would be `poll_elapsed` rising while cpu usage looks fine, add the stats back then.

Rejected: a schedule lag probe (a task that measures how late its `sleep` wakes). Catching spikes
needs sampling every 10–100ms and a peak tracker, and the result still only says tasks waited, not
why; the three signals above answer both at no runtime cost. What is lost is an actual latency
number.
