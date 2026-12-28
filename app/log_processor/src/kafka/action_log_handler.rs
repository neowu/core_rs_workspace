use std::collections::HashMap;

use framework::exception::Exception;
use framework::time::DateTime;
use framework::write_str;
use framework_clickhouse::ClickHouse;
use framework_clickhouse::ColumnWriter;
use framework_clickhouse::WriteColumn;
use framework_clickhouse::types::Decimal64;
use framework_kafka::consumer::Message;
use framework_macro::ApiType;
use framework_macro::ClickHouseRow;
use framework_macro::Validate;
use serde::Deserialize;

use crate::alert::Alert;
use crate::alert::AlertService;
use crate::alert::Source;
use crate::alert::severity;
use crate::kafka::LogResult;
use crate::state::AppState;

// action log message schema from java core-ng framework
#[derive(Debug, Deserialize, ApiType, Validate)]
pub(crate) struct ActionLogMessage {
    id: String,
    date: DateTime,
    app: String,
    host: String,
    result: String,
    action: String,
    clients: Option<Vec<String>>,
    ref_ids: Option<Vec<String>>,
    error_code: Option<String>,
    error_message: Option<String>,
    elapsed: i64,
    context: HashMap<String, Vec<Option<String>>>,
    stats: Option<HashMap<String, f64>>,
    perf_stats: Option<HashMap<String, PerformanceStatMessage>>,
    trace_log: Option<String>,
}

#[derive(Debug, Deserialize, ApiType)]
struct PerformanceStatMessage {
    total_elapsed: i64,
    count: i64,
    read_entries: Option<i64>,
    write_entries: Option<i64>,
    read_bytes: Option<i64>,
    write_bytes: Option<i64>,
}

impl PerformanceStatMessage {
    // the suffix each counter takes under the perf category's key; the four optional ones are
    // absent for categories that do not track them
    fn counters(&self) -> impl Iterator<Item = (&'static str, i64)> {
        [
            Some(("elapsed", self.total_elapsed)),
            Some(("count", self.count)),
            self.read_entries.map(|value| ("read_entries", value)),
            self.write_entries.map(|value| ("write_entries", value)),
            self.read_bytes.map(|value| ("read_bytes", value)),
            self.write_bytes.map(|value| ("write_bytes", value)),
        ]
        .into_iter()
        .flatten()
    }
}

pub(crate) async fn action_log_message_handler(
    state: &AppState,
    messages: Vec<Message<ActionLogMessage>>,
) -> Result<(), Exception> {
    // insert first, storing the logs matters more than alerting;
    // a failed insert still alerts, a clickhouse outage must not silence app errors
    let result = insert_to_clickhouse(&state.clickhouse, &messages).await;
    for message in &messages {
        alert(&state.alert_service, &message.payload);
    }
    result
}

fn alert(service: &AlertService, payload: &ActionLogMessage) {
    // only a failed message carries an error code
    let Some(error_code) = payload.error_code.as_deref() else { return };
    service.process(&Alert {
        source: Source::Action,
        id: &payload.id,
        app: &payload.app,
        severity: severity(&payload.result),
        error_code,
        error_message: payload.error_message.as_deref(),
        action: Some(&payload.action),
        host: None,
    });
}

#[derive(ClickHouseRow)]
#[table(name = "action")]
struct ActionRow<'a> {
    #[column(name = "timestamp")]
    timestamp: DateTime,
    #[column(name = "id")]
    id: &'a str,
    #[column(name = "app")]
    app: &'a str,
    #[column(name = "host")]
    host: &'a str,
    #[column(name = "result")]
    result: LogResult,
    #[column(name = "action")]
    action: &'a str,
    #[column(name = "ref_id")]
    ref_id: Option<&'a str>,
    #[column(name = "ref_ids")]
    ref_ids: &'a [String],
    #[column(name = "error_code")]
    error_code: Option<&'a str>,
    #[column(name = "error_message")]
    error_message: Option<&'a str>,
    #[column(name = "context")]
    context: SingleContext<'a>,
    #[column(name = "multi_context")]
    multi_context: MultiContext<'a>,
    #[column(name = "stats")]
    stats: ActionStats<'a>,
}

#[derive(ClickHouseRow)]
#[table(name = "trace")]
struct TraceRow<'a> {
    #[column(name = "timestamp")]
    timestamp: DateTime,
    #[column(name = "id")]
    id: &'a str,
    #[column(name = "app")]
    app: &'a str,
    #[column(name = "error_code")]
    error_code: Option<&'a str>,
    #[column(name = "content")]
    content: &'a str,
}

// one value goes into context, several into multi_context without the nulls java core-ng may send;
// `clients` joins under the "client" key. Both are views over the message, no map is built
struct SingleContext<'a>(&'a ActionLogMessage);

struct MultiContext<'a>(&'a ActionLogMessage);

impl WriteColumn for SingleContext<'_> {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_map(|map| {
            for (key, values) in &self.0.context {
                if let [Some(value)] = values.as_slice() {
                    map.entry(key, value)?;
                }
            }
            if let Some([client]) = self.0.clients.as_deref() {
                map.entry("client", client)?;
            }
            Ok(())
        })
    }
}

impl WriteColumn for MultiContext<'_> {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_map(|map| {
            for (key, values) in &self.0.context {
                if !matches!(values.as_slice(), [Some(_)]) {
                    map.entry(key, &Values(values))?;
                }
            }
            if let Some(clients) = self.0.clients.as_deref()
                && clients.len() != 1
            {
                map.entry("client", clients)?;
            }
            Ok(())
        })
    }
}

// a context value java core-ng sent as null is dropped rather than stored
struct Values<'a>(&'a [Option<String>]);

impl WriteColumn for Values<'_> {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_array(|array| {
            for value in self.0.iter().flatten() {
                array.item(value)?;
            }
            Ok(())
        })
    }
}

// elapsed and the perf_stat counters are flattened into the one stats map as the row is written,
// with keys formatted into one reused buffer, so nothing is collected per row
struct ActionStats<'a>(&'a ActionLogMessage);

impl WriteColumn for ActionStats<'_> {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_map(|map| {
            map.entry("elapsed", &Decimal64::<3>::from(self.0.elapsed as f64))?;
            for (key, value) in self.0.stats.iter().flatten() {
                map.entry(key, &Decimal64::<3>::from(*value))?;
            }
            let mut name = String::new();
            for (key, perf) in self.0.perf_stats.iter().flatten() {
                for (suffix, value) in perf.counters() {
                    name.clear();
                    write_str!(&mut name, "{key}_{suffix}");
                    map.entry(name.as_str(), &Decimal64::<3>::from(value as f64))?;
                }
            }
            Ok(())
        })
    }
}

async fn insert_to_clickhouse(
    clickhouse: &ClickHouse,
    messages: &[Message<ActionLogMessage>],
) -> Result<(), Exception> {
    let mut actions = Vec::with_capacity(messages.len());
    let mut traces = vec![];
    for message in messages {
        let payload = &message.payload;
        actions.push(to_action_row(payload));
        if let Some(content) = payload.trace_log.as_deref() {
            let trace = TraceRow {
                timestamp: payload.date,
                id: &payload.id,
                content,
                app: &payload.app,
                error_code: payload.error_code.as_deref(),
            };
            traces.push(trace);
        }
    }

    clickhouse.insert(&actions).await?;
    if !traces.is_empty() {
        clickhouse.insert(&traces).await?;
    }
    Ok(())
}

fn to_action_row(payload: &ActionLogMessage) -> ActionRow<'_> {
    // a single ref_id goes into ref_id; multiple ref_ids go into ref_ids.
    let (ref_id, ref_ids) = match payload.ref_ids.as_deref() {
        Some([id]) => (Some(id.as_str()), [].as_slice()),
        Some(ids) => (None, ids),
        None => (None, [].as_slice()),
    };

    ActionRow {
        timestamp: payload.date,
        id: &payload.id,
        app: &payload.app,
        host: &payload.host,
        result: LogResult::parse(&payload.result),
        action: &payload.action,
        ref_id,
        ref_ids,
        error_code: payload.error_code.as_deref(),
        error_message: payload.error_message.as_deref(),
        context: SingleContext(payload),
        multi_context: MultiContext(payload),
        stats: ActionStats(payload),
    }
}
