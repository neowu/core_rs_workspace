# log_processor_rs — design

## 1. Purpose

`log_processor_rs` is the ingestion tail of the framework's observability pipeline. Every application
built on `framework` publishes its action logs and metrics to NATS JetStream through
`framework_nats::appender`. This service is the single consumer on the other end: it drains those
subjects, writes them into ClickHouse for querying, raises Slack alerts on the WARN/ERROR ones, and
archives actions to GCS daily. It also hosts the monitors ported from the core-ng monitor, which watch
infrastructure no app reports on: kube pods, Elasticsearch and NATS so far (§8).

It is a background service only — no API surface beyond the loopback `/_sys/` routes (diagnostic and job trigger). Its contract is
entirely defined by the NATS subjects it consumes and the ClickHouse tables it owns.

## 2. Architecture

```mermaid
flowchart LR
    app["app<br/>(framework::log)"]
    nats["NATS JetStream<br/>stream &quot;log&quot;"]

    subgraph proc["log_processor_rs"]
        action["action consumer<br/>(batch, durable)"]
        metrics["metrics consumer<br/>(batch, durable)"]
        alert["AlertService<br/>(throttled, out of band)"]
        ch["ClickHouse insert"]
    end

    slack["Slack"]
    tables["log.action_rs / trace_rs / metrics_rs"]

    app -->|nats appender| nats
    nats -->|log.action| action
    nats -->|log.metrics| metrics
    action --> alert
    metrics --> alert
    action --> ch
    metrics --> ch
    alert --> slack
    ch --> tables
```

Two independent `BatchConsumer`s run as `System` services, one per subject, sharing an `Arc<AppState>`.
Each pulls up to 5 000 messages or waits 3 s, whichever comes first, then hands the whole batch to its
handler. One batch becomes one ClickHouse insert.

## 3. Module layout

| Path                          | Responsibility                                                                |
| ----------------------------- | ----------------------------------------------------------------------------- |
| `src/main.rs`                 | config, startup wiring, JetStream + ClickHouse schema init, graceful shutdown |
| `src/state.rs`                | `AppState` shared by consumers and jobs                                       |
| `src/nats.rs`                 | ClickHouse `Enum8` severity and its mapping from `framework::log::Severity`   |
| `src/nats/action_handler.rs`  | `ActionMessage` batch → `action_rs` + `trace_rs` rows                         |
| `src/nats/metrics_handler.rs` | `MetricsMessage` batch → `metrics_rs` rows                                    |
| `src/alert.rs`                | alert config, channel routing, throttling state and message formatting       |
| `src/alert/slack.rs`          | `chat.postMessage` client                                                     |
| `src/job.rs`                  | scheduled jobs: daily `action_rs` archive to GCS, the configured monitors     |
| `src/monitor.rs`              | monitor config, publishing what monitors find as metrics                      |
| `src/monitor/kube.rs`         | pod failure check, kube api client (in-cluster service account) and pod model |
| `src/monitor/es.rs`           | Elasticsearch node stats, high usage check, node stats api client and model   |
| `src/monitor/nats.rs`         | NATS server stats and high usage check                                        |

The crate uses the `foo.rs` + `foo/` module layout (no `mod.rs`), as the workspace `mod_module_files`
lint requires.

## 4. Startup and shutdown

`main()` runs in this order, and every step fails fast — a misconfigured service must not start half-alive:

1. `load_config!` loads `assets/conf.json`, `assets/alert.json` and `assets/monitor.json` (§9), resolving
   each `env:NAME` reference; a missing file or variable panics.
2. `System::init`.
3. `start_logger(ConsoleAppender)` — **not** the NATS appender. This service consumes the same stream
   it would publish to, so logging to NATS would make it amplify its own actions into a feedback loop.
4. `init_clickhouse` creates the `log` database and the three tables from `assets/clickhouse/*.sql`.
   Schema is idempotent DDL owned by this service; it is applied on every boot.
5. `init_jetstream` creates/updates the `log` stream (`log.>`, 7-day max age). Until every environment has consumers without
   ack, it also deletes both consumers, as an ack policy can't be updated. The recreated ones start with new messages, what was
   not consumed is skipped. It runs after `init_clickhouse`, whose failure would otherwise leave no consumer.
6. The scheduler starts by `System::start_scheduler`, both consumers by `SystemNatsExt::start_nats_batch_consumer`, with a shared cancellation token.

Shutdown drains in dependency order inside `system.run()`: the consumers stop (a batch always
completes before the cancellation check, so no batch is torn in half), then the executor is given 15 s
to flush in-flight Slack notifications, then the daemons stop together: the nats producer sends what the monitors
queued, the logger flushes.

## 5. Data flow

### 5.1 Action messages

`ActionMessage` carries the action's identity, severity, context, stats and — only for traced or failed
actions — the full log buffer. The handler walks the batch once and produces two row vectors:

- `action_rs`, one row per message.
- `trace_rs`, one row per message that carried `logs`. This is normally a small fraction of the batch,
  so the trace insert is skipped entirely when the vector is empty.

Two shape conversions happen in `to_action_row`:

- **context splitting** — the wire format is `Vec<(String, Vec<String>)>`. A key with exactly one value
  goes to `context Map(String, String)`; anything else goes to `multi_context Map(String, Array(String))`.
  Most context keys are single-valued, and keeping them in a scalar map makes the common
  `context['x'] = 'y'` query cheap.
- **ref_id splitting** — same idea: a single ref id lands in the indexed `ref_id` column, multiple ids
  land in `ref_ids`.

### 5.2 Metrics messages

A flat mapping into `metrics_rs`. `stats` and `info` become maps; `info` is ZSTD-compressed since it
holds repetitive host/version strings.

### 5.3 Delivery semantics

The consumers **don't ack** (`ack: false`, see [`nats.md`](nats.md#a-batch-consumer-can-go-without-acks)): a batch is
delivered at most once, the appender doesn't wait for an ack either. A failed ClickHouse insert, a killed process or a
connection that fails during a pull therefore drops the batch, with its alerts, rather than redelivering it. This is
deliberate: telemetry is not business data, and redelivery would risk duplicate rows in a table with no dedup key, which is
worse for the people reading the dashboards than a gap. Insert failures are logged as exceptions and
surface through the service's own metrics.

What was dropped is still in the stream for 7 days, a durable created by hand at a start sequence can replay it.

## 6. ClickHouse schema

All three tables share the same skeleton:

```sql
ENGINE = MergeTree
PARTITION BY toDate(timestamp)
ORDER BY (toStartOfHour(timestamp), app)
TTL timestamp + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1
```

- **Partition by day, order by (hour, app)** — every query is time-bounded and almost always
  app-bounded, so this prefix eliminates the vast majority of granules.
- **`ttl_only_drop_parts`** — expiry drops whole day-partitions instead of rewriting parts, which keeps
  retention cost near zero.
- **`LowCardinality`** on `app`, `host`, `kind`, `error_code` and map keys — these are dictionaries in
  practice, with cardinality in the tens or low hundreds.
- **Bloom filter indexes** on `id`, `ref_id` and `error_code` — the "find this one action" and "show me
  everything with this error code" lookups are point queries against a huge table.
- **`content` and `info` use `CODEC(ZSTD(3))`** — both are large and highly repetitive.

`severity` is `Enum8('INFO' = 1, 'WARN' = 2, 'ERROR' = 3)`. The local `nats::Severity` mirrors
`framework::exception::Severity`'s discriminants exactly: the JSON message carries the name, RowBinary carries
the `i8`, and the two must not drift.

### 6.1 GCS archive

`archive_to_gcs_job` runs daily at 08:00 UTC and exports yesterday's `action_rs` partition to
`log/action_rs/{year}/action_rs-{date}.parquet` through ClickHouse's `gcs(gcs_archive, ...)` table
function; the `gcs_archive` named collection must exist on the ClickHouse server. The 8-hour delay lets
long actions finish, since `timestamp` is an action's start time. `trace_rs` and `metrics_rs` are not
archived. `PUT /_sys/job/trigger` with `{"job": "archive_to_gcs_job"}` reruns it on demand.

## 7. Alerting

### 7.1 Entry points

`AlertService` takes the wire types directly:

```rust
pub(crate) fn process_action(&self, message: &ActionMessage)
pub(crate) fn process_metrics(&self, message: &MetricsMessage)
```

Both drop `Severity::Info` before doing anything else. The overwhelming majority of actions are INFO, so
this check runs before any allocation or lock acquisition. The internal `Alert<'_>` struct — a borrowed
view of the fields alerting cares about — never leaves the module, so the handlers do not need to know
how an alert is shaped.

Each handler inserts the batch into ClickHouse first, then walks it a second time to alert. Storing the
logs matters more than alerting, and the second pass costs nothing next to the insert. A failed insert
still alerts before the handler returns the error: a ClickHouse outage must not silence app errors.

### 7.2 Routing

Ported from the core-ng monitor. `notifications` in `alert.json` is an ordered list of rules, each a channel plus
optional conditions:

| condition     | matches                                             |
| ------------- | --------------------------------------------------- |
| `severity`    | `ERROR` or `WARN`                                   |
| `sources`     | the log stream the alert came from: `action`, `metrics` |
| `apps`        | app name                                            |
| `error_codes` | error code, `UNASSIGNED` for a missing one          |

An absent or empty condition matches everything, and all conditions of a rule must match. An alert goes
to every channel with a matching rule, once per channel even when several of its rules match. An alert
no rule matches is dropped before throttling, so it takes no stats slot.

`sources` replaces core-ng's `indices`, which named Elasticsearch indices (`trace` → `action`,
`stat` → `metrics`). core-ng's `ignoreErrors` / `criticalErrors` are not ported: the interval depends on
severity only (§7.3), and an error not worth alerting should not be logged as WARN/ERROR by the app.

Unknown fields in the alert config are rejected at startup, since a mistyped condition would otherwise
silently match everything.

### 7.3 Throttling

State is a `Mutex<HashMap<String, AlertStat>>` keyed by `{app}/{severity}/{error_code}`, with a missing
error code normalised to `UNASSIGNED`.

Severity is part of the key even though the requirement reads "same app and error_code". WARN and ERROR
can share an error code, and the two intervals are only well defined if they are counted separately.

| severity | notification interval |
| -------- | --------------------- |
| ERROR    | 5 minutes             |
| WARN     | 4 hours               |

Within an interval the alert is suppressed and a counter increments. The first alert past the interval
notifies and reports how many were suppressed, then resets. The count is omitted from the message when
it is zero (the first notification of a key has nothing to count).

Message format:

```
[3] ERROR: prod / my-app
id: 01H...
error_code: DB_TIMEOUT
message: connection timed out
```

State is bounded by `MAX_STATS = 1_000`. When full, entries older than `WARN_INTERVAL` are evicted —
those would have notified on their next alert anyway, so eviction only loses a suppressed count, never a
notification.

**The state is per process and in memory only.** Running more than one replica multiplies the
notification rate by the replica count. This was an explicit simplification: alerting is a single-writer
concern here, and a shared store would be a disproportionate dependency for it.

### 7.4 Not blocking ingestion

Notification is dispatched with `spawn_action!` onto the framework executor, never awaited inline:

```rust
spawn_action!("notify_slack", async move { slack.send(&channel, severity, &message).await });
```

One task is spawned per channel, so a failing channel does not hold back the others.

Slack is a third-party HTTP dependency on the hot path of every log batch. If it were awaited inline, a
slow or failing Slack would stall ingestion and could fail the batch. Off the path, the worst case is a
lost notification, logged as an exception in its own action.

Only the client is shared with the spawned task, not the whole service — the task has no business
holding the stats mutex. The `Arc` is an implementation detail of how `AlertService` notifies.

### 7.5 Slack client

A port of the Java `SlackClient`, minus the weekly colour rotation. It posts a single attachment to
`chat.postMessage` on the channel it is given; routing belongs to `AlertService`.

Slack answers `200` with `{"ok": false}` on business errors (`invalid_auth`, `channel_not_found`), so the
response body is parsed and checked, not just the status code.

## 8. Monitor

Ported from the core-ng monitor. Each monitor under `src/monitor/` is a scheduled job watching
infrastructure no app reports on. More monitors are expected, they all follow the same rules:

- What a monitor finds is published to `log.metrics` as a `MetricsMessage`, not stored or alerted in
  process: it then takes the same path as the metrics of any app, stored in `metrics_rs` and routed /
  throttled by §7. `Monitor` owns the one producer every monitor publishes through.
- If a monitor itself fails (target down, no permission), the job publishes an ERROR `FAILED_TO_COLLECT`
  with the exception as `info.stack_trace`. The service logs to console only, so its failed job action
  would never alert.
- A monitor is scheduled only when configured (§9), `job::schedule_monitors` adds the jobs.
- Every replica runs the jobs, so more than one replica publishes everything more than once; the alert
  throttling absorbs it only when one replica consumes the metrics (§7.3).

### 8.1 Kube

`kube_monitor_job` runs every 30 s, lists the pods of each configured namespace and reports a pod when:

| state                                                                  | error message                    |
| ---------------------------------------------------------------------- | -------------------------------- |
| deletion requested 5 minutes ago and still present                     | `pod is still in deletion`       |
| phase `Failed` / `Unknown`                                             | `unexpected pod phase`           |
| `Pending`, a container waiting on `ImagePullBackOff`                   | `ImagePullBackOff: {message}`    |
| `Pending`, `PodScheduled` is `False` for 5 minutes                     | `{reason}: {message}`            |
| `Running`, a container waiting on `CrashLoopBackOff`                   | `CrashLoopBackOff: {message}`    |
| `Running`, a container not ready whose last state is terminated        | `pod was terminated`             |
| anything else not all-ready 5 minutes after start (or creation)        | `pod is not in ready state`      |

`Succeeded` pods and pods within the 5 minute grace period are fine.

- A failing pod is an ERROR with `error_code` `POD_FAILURE`, `info.pod` holds the pod as json.
- `app` is the pod's `app` label, the pod name without one; `host` is the pod name. Throttling is per
  app, so the failing pods of one deployment make one alert.
- `FAILED_TO_COLLECT` is published under this app's own name.

`KubeClient` only supports in-cluster auth: it trusts the service account `ca.crt` only, and sends the
service account token, read on every call since kube rotates it. The service account needs `list` on
`pods` in each monitored namespace. A missing `ca.crt` fails startup.

Not ported: core-ng cached the token for 10 minutes; a file read every 30 s is not worth the state.

### 8.2 Elasticsearch

`es_monitor_job` runs every 10 s and calls `GET {url}/_nodes/stats` of each configured cluster, one
node's url is enough to get the stats of all. It publishes one message per node, `app` is the configured
cluster name and `host` the node name. A cluster that fails is published as `FAILED_TO_COLLECT` under
its own name and does not stop the others.

| stat                                             | value                                              |
| ------------------------------------------------ | -------------------------------------------------- |
| `es_disk_used`, `es_disk_max`                    | bytes                                              |
| `es_cpu_usage`                                   | percent, of the host unless the pod has a cpu limit |
| `es_heap_used`, `es_heap_max`, `es_non_heap_used` | bytes                                              |
| `es_docs`                                        | document count                                     |

Stats are integers like every other metric, so `es_cpu_usage` is a percent where core-ng had a ratio.

High usage is checked against a threshold per resource (defaults: disk 0.7, cpu 0.5, heap 0.8) and
reported as a WARN `HIGH_DISK_USAGE` / `HIGH_CPU_USAGE` / `HIGH_HEAP_USAGE`. Only the first resource in
that order is reported: a full disk has to be expanded immediately.

The monitor keeps no state between runs. Not ported from core-ng: the gc stats, which were deltas of
counters, and the escalation of a usage staying high from WARN to ERROR.

### 8.3 NATS

`nats_monitor_job` runs every 10 s and calls the monitoring port of every configured server, `GET {url}/varz`
and `GET {url}/jsz`. A server only reports itself, so unlike es every server of a cluster
is listed. `app` is the configured cluster name and `host` the host of the server's url (`nats-0.nats`),
not its `server_name`: that is whatever the server conf sets (the server id by default), unique only if
the conf makes it so. A server that fails is published as `FAILED_TO_COLLECT` under the same host and
does not stop the others.

One message per server:

| stat                                                        | value                                                    |
| ----------------------------------------------------------- | -------------------------------------------------------- |
| `nats_disk_used`, `nats_disk_max`                           | bytes, the JetStream store and its `max_storage`         |
| `nats_mem_used`, `nats_mem_max`                             | bytes, rss and `GOMEMLIMIT`; no max if it is not set     |
| `nats_cpu_usage`                                            | percent of the cores nats can use (`gomaxprocs`)         |
| `nats_connections`, `nats_subscriptions`                    | current count                                            |
| `nats_slow_consumers`, `nats_in_msgs`, `nats_out_msgs`, `nats_in_bytes`, `nats_out_bytes`, `nats_jetstream_api_errors` | counters since the server started |

High usage is checked like es (defaults: disk 0.7, mem 0.8, cpu 0.5) and reported as a WARN
`HIGH_DISK_USAGE` / `HIGH_MEM_USAGE` / `HIGH_CPU_USAGE`, only the first in that order: JetStream rejects
publish once its store is full.

- Disk is the JetStream store against `max_storage`, nats does not report the filesystem. Without
  `max_store` in the server conf nats sets it to the disk free at startup, so set it explicitly when
  the volume is shared or resized.
- Memory is only checked when the server runs with `GOMEMLIMIT` (the helm chart derives it from the pod
  memory limit), nats knows no other max.

Streams and consumers are not reported, the monitor is one message per server. The apps cover them from
their own side: a producer records `nats_write_messages` / `nats_write_bytes`, a consumer
`nats_read_messages` / `nats_read_bytes` and `nats_consumer_lag` in the action that handles it, a WARN
`NATS_LONG_CONSUMER_LAG` over its threshold (see [`nats.md`](nats.md)), and the store filling up is
`HIGH_DISK_USAGE`. Not covered:

- a consumer that stopped consuming records no lag, only its pod failing (§8.1) would show;
- the two consumers of this service: it logs to console only (§4), so its own lag warning never alerts.

The counters are published as is, the monitor keeps no state to turn them into rates.

## 9. Configuration

Config is split into three files under `assets/`, each the only source of its part and all required;
a deployment mounts its own file over any of them (see `config.md`). The split lets alert routing and
monitors change without touching the connection config. Secrets are `env:` references.

- `conf.json`: `nats_url` and `clickhouse`.
- `alert.json`: alert routing (§7).
- `monitor.json`: monitors (§8).

`alert.json`:

```json
{
  "env": "prod",
  "slack_token": "env:SLACK_TOKEN",
  "notifications": [
    {"channel": "C01", "severity": "ERROR", "sources": ["action", "metrics"]},
    {"channel": "C02", "severity": "WARN"},
    {"channel": "C03", "apps": ["website"], "error_codes": ["API_CHANGED"]}
  ]
}
```

`monitor.json`:

```json
{
  "kube": {"namespaces": ["default", "app"]},
  "es": {
    "log-es": {"url": "http://es-0.es:9200", "high_disk_usage_threshold": 0.8}
  },
  "nats": {
    "nats": {"urls": ["http://nats-0.nats:8222", "http://nats-1.nats:8222"], "high_disk_usage_threshold": 0.8}
  }
}
```

Each monitor is optional, `{}` runs none. `kube` only works within a cluster, so the dev config
leaves it out; an empty namespace list fails startup. `es` maps a cluster name to its config, the three
`high_{cpu,heap,disk}_usage_threshold` are optional ratios within 0..=1. `nats` maps a cluster name to
the monitoring urls of its servers, with optional `high_{cpu,mem,disk}_usage_threshold`. Unknown fields
are rejected.

Alerting is always on: an empty token, an empty notification list or an empty channel fails startup.
`env` is required and prefixes the app name in the message, to tell environments apart
in a shared workspace.

## 10. Deployment

Two-stage Dockerfile: `rust:trixie` builds the release binary, `debian:trixie-slim` runs it as uid 1000
with only the binary, `assets/`, and the CA bundle (needed for the outbound HTTPS call to Slack).

The service is horizontally scalable for ingestion — both consumers are durable pull consumers, so
adding replicas splits the batches — but see §7.3 for the alerting caveat.

## 11. Testing

Unit tests cover the pure logic, which is where the behaviour actually lives:

- `to_action_row` — context and ref_id splitting in all four shapes.
- `alert_key` / `message` — key composition, the `UNASSIGNED` fallback, presence and absence of the count.
- `AlertService::check` — first alert, suppression inside the interval, suppressed count on the next
  notification, the longer WARN interval, per-severity independence, and eviction when full.
- `monitor::kube::check` — each pod failure state and the grace periods, against a fixed `now`.
- `monitor::es::collect` — stats, high usage and resource priority;
  `parse_response` — a response with failed nodes is an error.
- `monitor::nats::collect` — the server message, high usage and resource priority, memory without
  `GOMEMLIMIT`; `monitor::nats::host` — the host of a monitoring url.
- `AlertService::channels` — routing by severity, source, app and error code, channel dedup, and the
  rejection of unknown config fields.

`check` is tested against `Instant` by rewinding every entry's `last_sent` rather than sleeping, so the
suite stays fast and the 4-hour WARN interval is testable at all.

The NATS and ClickHouse paths have no unit tests — they are thin adapters whose behaviour is the external
system's. They are covered by the e2e suite under `test/`, which requires those services to be running.
