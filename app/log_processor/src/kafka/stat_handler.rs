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
use crate::alert::Alert;
use crate::alert::AlertService;
use crate::alert::Source;
use crate::alert::severity;
use crate::kafka::OptionMap;
use crate::kafka::Stats;

// stat message schema from java core-ng framework
#[derive(Debug, Deserialize, ApiType, Validate)]
pub(crate) struct StatMessage {
    id: String,
    date: DateTime,
    app: String,
    host: Option<String>,
    result: String,
    error_code: Option<String>,
    error_message: Option<String>,
    stats: Option<HashMap<String, f64>>,
    info: Option<HashMap<String, String>>,
}

pub(crate) async fn stat_message_handler(
    state: Arc<AppState>,
    messages: Vec<Message<StatMessage>>,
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

fn alert(service: &AlertService, payload: &StatMessage) {
    // only a failed message carries an error code
    let Some(error_code) = payload.error_code.as_deref() else { return };
    service.process(&Alert {
        source: Source::Stat,
        id: &payload.id,
        app: &payload.app,
        severity: severity(&payload.result),
        error_code,
        error_message: payload.error_message.as_deref(),
        action: None,
        host: payload.host.as_deref(),
    });
}

#[derive(Row, Serialize)]
struct StatRow<'a> {
    timestamp: DateTime64,
    id: &'a str,
    app: &'a str,
    host: &'a str,
    result: StatResult,
    error_code: Option<&'a str>,
    error_message: Option<&'a str>,
    stats: Stats<'a>,
    info: OptionMap<'a, String>,
}

// Enum8('OK' = 1, 'WARN' = 2, 'ERROR' = 3)
#[derive(Enum8)]
enum StatResult {
    Ok = 1,
    Warn = 2,
    Error = 3,
}

async fn insert_to_clickhouse(clickhouse: &ClickHouse, messages: &[Message<StatMessage>]) -> Result<(), Exception> {
    let stats: Vec<StatRow> = messages.iter().map(|message| to_stat_row(&message.payload)).collect();
    clickhouse.insert("stat", &stats).await
}

fn to_stat_row(payload: &StatMessage) -> StatRow<'_> {
    StatRow {
        timestamp: payload.date.into(),
        id: &payload.id,
        app: &payload.app,
        host: payload.host.as_deref().unwrap_or_default(),
        result: to_stat_result(&payload.result),
        error_code: payload.error_code.as_deref(),
        error_message: payload.error_message.as_deref(),
        // the stat table has no elapsed of its own, the message is already a bag of numbers
        stats: Stats { elapsed: None, stats: payload.stats.as_ref() },
        info: OptionMap(payload.info.as_ref()),
    }
}

fn to_stat_result(result: &str) -> StatResult {
    match result {
        "WARN" => StatResult::Warn,
        "ERROR" => StatResult::Error,
        _ => StatResult::Ok,
    }
}
