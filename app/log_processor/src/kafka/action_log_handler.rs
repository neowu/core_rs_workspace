use std::collections::HashMap;
use std::sync::Arc;

use framework::exception::Exception;
use framework::time::DateTime;
use framework::write_str;
use framework_clickhouse::ClickHouse;
use framework_clickhouse::clickhouse;
use framework_clickhouse::clickhouse::Row;
use framework_clickhouse::types::DateTime64;
use framework_clickhouse::types::Decimal64;
use framework_kafka::consumer::Message;
use framework_macro::ApiType;
use framework_macro::Enum8;
use framework_macro::Validate;
use serde::Deserialize;
use serde::Serialize;
use serde::Serializer;
use serde::ser::SerializeMap as _;
use serde::ser::SerializeSeq as _;

use crate::AppState;
use crate::alert::Alert;
use crate::alert::AlertService;
use crate::alert::Source;
use crate::alert::severity;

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
    fn counters(&self) -> impl Iterator<Item = (&'static str, i64)> + Clone {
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
    state: Arc<AppState>,
    messages: Vec<Message<ActionLogMessage>>,
) -> Result<(), Exception> {
    // insert first, storing the logs matters more than alerting;
    // a failed insert still alerts, a clickhouse outage must not silence app errors
    let result = insert_to_clickhouse(&state.clickhouse, &messages).await;
    if let Some(service) = &state.alert_service {
        for message in &messages {
            alert(service, &message.payload);
        }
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

#[derive(Row, Serialize)]
struct ActionRow<'a> {
    timestamp: DateTime64,
    id: &'a str,
    app: &'a str,
    host: &'a str,
    result: ActionResult,
    action: &'a str,
    ref_id: Option<&'a str>,
    ref_ids: &'a [String],
    error_code: Option<&'a str>,
    error_message: Option<&'a str>,
    context: SingleContext<'a>,
    multi_context: MultiContext<'a>,
    stats: ActionStats<'a>,
}

// Enum8('OK' = 1, 'WARN' = 2, 'ERROR' = 3)
#[derive(Enum8)]
enum ActionResult {
    Ok = 1,
    Warn = 2,
    Error = 3,
}

#[derive(Row, Serialize)]
struct TraceRow<'a> {
    timestamp: DateTime64,
    id: &'a str,
    app: &'a str,
    error_code: Option<&'a str>,
    content: &'a str,
}

// one value goes into context, several into multi_context without the nulls java core-ng may send;
// `clients` joins under the "client" key. Both are views over the message, no map is built
struct SingleContext<'a>(&'a ActionLogMessage);

struct MultiContext<'a>(&'a ActionLogMessage);

const fn is_single(values: &[Option<String>]) -> bool {
    matches!(values, [Some(_)])
}

impl Serialize for SingleContext<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let payload = self.0;
        let clients = payload.clients.as_deref().unwrap_or_default();
        let entries =
            payload.context.values().filter(|values| is_single(values)).count() + usize::from(clients.len() == 1);
        let mut map = serializer.serialize_map(Some(entries))?;
        for (key, values) in &payload.context {
            if let [Some(value)] = values.as_slice() {
                map.serialize_entry(key, value)?;
            }
        }
        if let [client] = clients {
            map.serialize_entry("client", client)?;
        }
        map.end()
    }
}

impl Serialize for MultiContext<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let payload = self.0;
        let clients = payload.clients.as_deref();
        let entries = payload.context.values().filter(|values| !is_single(values)).count()
            + usize::from(clients.is_some_and(|clients| clients.len() != 1));
        let mut map = serializer.serialize_map(Some(entries))?;
        for (key, values) in &payload.context {
            if !is_single(values) {
                map.serialize_entry(key, &Values(values))?;
            }
        }
        if let Some(clients) = clients
            && clients.len() != 1
        {
            map.serialize_entry("client", clients)?;
        }
        map.end()
    }
}

// a context value java core-ng sent as null is dropped rather than stored
struct Values<'a>(&'a [Option<String>]);

impl Serialize for Values<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.iter().flatten().count()))?;
        for value in self.0.iter().flatten() {
            seq.serialize_element(value)?;
        }
        seq.end()
    }
}

// elapsed and the perf_stat counters are flattened into the one stats map as the row is written,
// with keys formatted into one reused buffer, so nothing is collected per row
struct ActionStats<'a>(&'a ActionLogMessage);

impl Serialize for ActionStats<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let payload = self.0;
        let perf_stats = payload.perf_stats.iter().flatten();
        let entries = 1
            + payload.stats.as_ref().map_or(0, HashMap::len)
            + perf_stats.clone().map(|(_, perf)| perf.counters().count()).sum::<usize>();
        let mut map = serializer.serialize_map(Some(entries))?;
        map.serialize_entry("elapsed", &Decimal64::<3>::from(payload.elapsed as f64))?;
        for (key, value) in payload.stats.iter().flatten() {
            map.serialize_entry(key, &Decimal64::<3>::from(*value))?;
        }
        let mut name = String::new();
        for (key, perf) in perf_stats {
            for (suffix, value) in perf.counters() {
                name.clear();
                write_str!(&mut name, "{key}_{suffix}");
                map.serialize_entry(name.as_str(), &Decimal64::<3>::from(value as f64))?;
            }
        }
        map.end()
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
                timestamp: payload.date.into(),
                id: &payload.id,
                content,
                app: &payload.app,
                error_code: payload.error_code.as_deref(),
            };
            traces.push(trace);
        }
    }

    clickhouse.insert("action", &actions).await?;
    if !traces.is_empty() {
        clickhouse.insert("trace", &traces).await?;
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
        timestamp: payload.date.into(),
        id: &payload.id,
        app: &payload.app,
        host: &payload.host,
        result: to_action_result(&payload.result),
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

fn to_action_result(result: &str) -> ActionResult {
    match result {
        "WARN" => ActionResult::Warn,
        "ERROR" => ActionResult::Error,
        _ => ActionResult::Ok,
    }
}
