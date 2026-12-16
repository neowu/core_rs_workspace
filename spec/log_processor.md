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
- Alerting is the same as [log_processor_rs §7](log_processor_rs.md#7-alerting): the optional `alert`
  config routes failed messages to Slack channels by `severity`, `sources`, `apps` and `error_codes`,
  throttled per app / severity / error code. The alert code is duplicated, not shared: the two
  processors read different message schemas and deploy independently. Differences here:
  - Handlers insert first and alert after, even when the insert failed, same as `log_processor_rs`.
  - `sources` are `action`, `stat` and `event`, one per topic.
  - A message alerts only when it has an error code, as java core-ng sets one on every WARN / ERROR;
    result `WARN` is a WARN alert, anything else an ERROR.
  - The message shows `host` for a stat and `action` for an action or event.
- Retention is 30 days by table TTL. `archive_to_gcs_job` exports the previous day's `action` and
  `event` rows to GCS as parquet daily at 8:00 UTC; `stat` is not archived.
