# Log processor

Code: [`app/log_processor/src`](../app/log_processor/src), schema:
[`assets/clickhouse`](../app/log_processor/assets/clickhouse).

- The `event-v2` topic and `EventMessage` come from [`app/log_interface`](../app/log_interface/src/lib.rs),
  shared with `log_collector`, which produces them.
- ClickHouse is the only output and is required: Elasticsearch and Kibana are retired. Startup
  creates the `log` database and the `action`, `trace`, `event` and `stat` tables, and fails if
  ClickHouse is unreachable.
- The ClickHouse client reuses the last resolved IP when DNS fails, see
  [http client](http_client.md#fallback-dns-cache).
- Rows borrow strings and collections from the original Kafka batch, see
  [clickhouse](clickhouse.md). A failed insert fails the batch.
- Action rows are inserted before trace rows. Only messages with a trace produce a trace row,
  including empty traces; no trace insert is sent when all traces are absent.
- Action context with a single value goes to `context`, anything else to `multi_context` with nulls
  dropped; `clients` joins under the `client` key. A single ref id goes to `ref_id`, several to
  `ref_ids`. `elapsed` and perf stat counters are flattened into `stats`.
- `correlation_ids` of the action message is not stored.
- Alerting is the same as [log_processor_rs §7](log_processor_rs.md#7-alerting): `assets/alert.json`,
  required and separate from `conf.json`, routes failed messages to Slack channels by `severity`,
  `sources`, `apps` and `error_codes`, throttled per app / severity / error code. The alert code is duplicated, not shared: the two
  processors read different message schemas and deploy independently. Differences here:
  - Handlers insert first and alert after, even when the insert failed, same as `log_processor_rs`.
  - `sources` are `action`, `stat` and `event`, one per topic.
  - A message alerts only when it has an error code, as java core-ng sets one on every WARN / ERROR;
    result `WARN` is a WARN alert, anything else an ERROR.
  - The message shows `host` for a stat and `action` for an action or event.
- Retention is 30 days by table TTL. `archive_to_gcs_job` exports the previous day's `action` and
  `event` rows to GCS as parquet daily at 8:00 UTC; `stat` is not archived.
- Config is three required files under `assets/`: `conf.json` (`kafka_servers`, `clickhouse`), `alert.json`
  and `monitor.json`, split for the same reason as in `log_processor_rs`.

## Monitor

Code: [`src/monitor.rs`](../app/log_processor/src/monitor.rs), same structure and rules as
[log_processor_rs §8](log_processor_rs.md#8-monitor), for what only concerns java core-ng apps:

- What a monitor finds is published to the `stat` topic as a `StatMessage`, then stored and alerted
  like the stat of any app. `Monitor` owns the one kafka producer.
- A failed monitor publishes an ERROR `FAILED_TO_COLLECT` with `info.stack_trace`, as this app logs to
  console only.
- A monitor is scheduled only when configured in `monitor.json`, `{}` runs none; unknown fields are
  rejected.

### API

Ported from core-ng monitor `APIMonitorJob`. `monitor.json`:

```json
{"api": {"services": ["https://website", "https://backoffice"]}}
```

`api_monitor_job` runs every 10 minutes and calls `GET {service}/_sys/api` and
`GET {service}/_sys/api/message` of every service, with any cert accepted. A definition is compared
with the one of the previous run of the same `app` when its `version` (hash of the definition) differs:

| change                                                                              | request      | response / message |
| ----------------------------------------------------------------------------------- | ------------ | ------------------ |
| added method, type, message publisher, field; renamed method, request / message type | compatible   | compatible         |
| added / removed `@Deprecated`, removed deprecated method, removed message publisher  | compatible   | compatible         |
| removed method not deprecated; changed path param, request or response type          | incompatible | incompatible       |
| changed field type, changed bean to enum, removed or changed enum value              | incompatible | incompatible       |
| added `@NotNull` field, added `@NotNull` to field                                    | incompatible | compatible         |
| removed field                                                                       | compatible   | incompatible if `@NotNull` |
| removed `@NotNull` from field, added enum value                                      | compatible   | incompatible       |

- A method is identified by http method and path, a publisher by topic. Types are compared from the
  methods / topics using them, since request or response decides what is compatible; a type only
  reachable from neither is compared as response.
- A removed type follows what removed its reference: compatible if only removed compatibly (deprecated
  method, publisher, nullable or request field), otherwise incompatible.
- Any incompatible change publishes an ERROR, otherwise a WARN, with `error_code` `API_CHANGED` /
  `MESSAGE_API_CHANGED` under the app whose api changed, no host. `error_message` lists the
  `*incompatible changes*` then the `*compatible changes*`, in the order of the definition.
- A service that fails is published as `FAILED_TO_COLLECT` under this app's name with the service url as
  host, and does not stop the others.
- Previous definitions are kept in memory only: nothing is reported on the first run after start, so a
  change deployed while this app restarts is missed, and every replica reports a change once.

Differences from core-ng: changes are listed in definition order where core-ng had hash order, a type
referring to itself is handled, and `Map<K, List<V>>` is printed with its closing bracket.

The definitions, validators and job are the `monitor::api` module
([`src/monitor/api.rs`](../app/log_processor/src/monitor/api.rs)). The validator tests are unit tests of
their modules and read the api definitions of the core-ng monitor tests from
[`tests/assets/`](../app/log_processor/tests/assets) (`app` and `version` added).
