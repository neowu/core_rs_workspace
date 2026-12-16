use std::collections::HashMap;
use std::sync::Arc;

use framework::exception::Exception;
use framework_clickhouse::ClickHouse;
use framework_clickhouse::clickhouse;
use framework_clickhouse::clickhouse::Row;
use framework_clickhouse::types::DateTime64;
use framework_kafka::consumer::Message;
use framework_macro::Enum8;
use log_interface::EventMessage;
use serde::Serialize;

use crate::AppState;
use crate::alert::Alert;
use crate::alert::AlertService;
use crate::alert::Source;
use crate::alert::severity;
use crate::kafka::OptionMap;
use crate::kafka::Stats;

pub(crate) async fn event_message_handler(
    state: Arc<AppState>,
    messages: Vec<Message<EventMessage>>,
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

fn alert(service: &AlertService, payload: &EventMessage) {
    // only a failed message carries an error code
    let Some(error_code) = payload.error_code.as_deref() else { return };
    service.process(&Alert {
        source: Source::Event,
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
