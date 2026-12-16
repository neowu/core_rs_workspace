use std::collections::HashMap;
use std::sync::Arc;

use framework::exception::Exception;
use framework::time::DateTime;
use framework_clickhouse::ClickHouse;
use framework_clickhouse::clickhouse;
use framework_clickhouse::clickhouse::Row;
use framework_clickhouse::types::DateTime64;
use framework_kafka::consumer::Message;
use framework_macro::ApiType;
use framework_macro::Enum8;
use framework_macro::Validate;
use serde::Deserialize;
use serde::Serialize;

use crate::AppState;
use crate::kafka::OptionMap;
use crate::kafka::Stats;

// event message schema from java core-ng framework
#[derive(Debug, Deserialize, ApiType, Validate)]
pub(crate) struct EventMessage {
    id: String,
    timestamp: DateTime, // server received_time
    app: String,
    client_timestamp: DateTime,
    result: String,
    action: String,
    error_code: Option<String>,
    error_message: Option<String>,
    elapsed: i64,
    context: HashMap<String, String>,
    stats: Option<HashMap<String, f64>>,
    info: Option<HashMap<String, String>>,
}

pub(crate) async fn event_message_handler(
    state: Arc<AppState>,
    messages: Vec<Message<EventMessage>>,
) -> Result<(), Exception> {
    insert_to_clickhouse(&state.clickhouse, &messages).await?;
    Ok(())
}

#[derive(Row, Serialize)]
struct EventRow<'a> {
    timestamp: DateTime64,
    id: &'a str,
    app: &'a str,
    client_timestamp: DateTime64,
    result: EventResult,
    action: &'a str,
    error_code: Option<&'a str>,
    error_message: Option<&'a str>,
    context: &'a HashMap<String, String>,
    stats: Stats<'a>,
    info: OptionMap<'a, String>,
}

// Enum8('OK' = 1, 'WARN' = 2, 'ERROR' = 3)
#[derive(Enum8)]
enum EventResult {
    Ok = 1,
    Warn = 2,
    Error = 3,
}

async fn insert_to_clickhouse(clickhouse: &ClickHouse, messages: &[Message<EventMessage>]) -> Result<(), Exception> {
    let events: Vec<EventRow> = messages.iter().map(|message| to_event_row(&message.payload)).collect();
    clickhouse.insert("event", &events).await
}

fn to_event_row(payload: &EventMessage) -> EventRow<'_> {
    EventRow {
        timestamp: payload.timestamp.into(),
        id: &payload.id,
        app: &payload.app,
        client_timestamp: payload.client_timestamp.into(),
        result: to_event_result(&payload.result),
        action: &payload.action,
        error_code: payload.error_code.as_deref(),
        error_message: payload.error_message.as_deref(),
        context: &payload.context,
        // elapsed is flattened into the numeric stats map, same as the action table
        stats: Stats { elapsed: Some(payload.elapsed), stats: payload.stats.as_ref() },
        info: OptionMap(payload.info.as_ref()),
    }
}

fn to_event_result(result: &str) -> EventResult {
    match result {
        "WARN" => EventResult::Warn,
        "ERROR" => EventResult::Error,
        _ => EventResult::Ok,
    }
}
