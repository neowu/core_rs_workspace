use std::collections::HashMap;

use framework::exception::Exception;
use framework::time::DateTime;
use framework_clickhouse::ClickHouse;
use framework_kafka::consumer::Message;
use log_interface::EventMessage;
use serde::Serialize;

use crate::alert::Alert;
use crate::alert::AlertService;
use crate::alert::Source;
use crate::alert::severity;
use crate::kafka::LogResult;
use crate::kafka::OptionMap;
use crate::kafka::Stats;
use crate::state::AppState;

pub(crate) async fn event_message_handler(
    state: &AppState,
    messages: Vec<Message<EventMessage>>,
) -> Result<(), Exception> {
    // insert first, storing the logs matters more than alerting;
    // a failed insert still alerts, a clickhouse outage must not silence app errors
    let result = insert_to_clickhouse(&state.clickhouse, &messages).await;
    for message in &messages {
        alert(&state.alert_service, &message.payload);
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

#[derive(Serialize)]
struct EventRow<'a> {
    timestamp: DateTime,
    id: &'a str,
    app: &'a str,
    client_timestamp: DateTime,
    result: LogResult,
    action: &'a str,
    error_code: Option<&'a str>,
    error_message: Option<&'a str>,
    context: &'a HashMap<String, String>,
    stats: Stats<'a>,
    info: OptionMap<'a, String>,
}

async fn insert_to_clickhouse(clickhouse: &ClickHouse, messages: &[Message<EventMessage>]) -> Result<(), Exception> {
    let events: Vec<EventRow> = messages.iter().map(|message| to_event_row(&message.payload)).collect();
    clickhouse.insert("event", &events).await
}

fn to_event_row(payload: &EventMessage) -> EventRow<'_> {
    EventRow {
        timestamp: payload.timestamp,
        id: &payload.id,
        app: &payload.app,
        client_timestamp: payload.client_timestamp,
        result: LogResult::parse(&payload.result),
        action: &payload.action,
        error_code: payload.error_code.as_deref(),
        error_message: payload.error_message.as_deref(),
        context: &payload.context,
        // elapsed is flattened into the numeric stats map, same as the action table
        stats: Stats { elapsed: Some(payload.elapsed), stats: payload.stats.as_ref() },
        info: OptionMap(payload.info.as_ref()),
    }
}
