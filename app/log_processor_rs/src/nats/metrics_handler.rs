use std::borrow::Cow;
use std::sync::Arc;

use framework::appender::MetricsMessage;
use framework::exception::Exception;
use framework_clickhouse::ClickHouse;
use framework_clickhouse::clickhouse;
use framework_clickhouse::clickhouse::Row;
use framework_clickhouse::types::DateTime64;
use framework_clickhouse::types::Map;
use framework_nats::consumer::Message;
use serde::Serialize;

use crate::AppState;
use crate::nats::Severity;

// borrows from the message, same as ActionRow
#[derive(Row, Serialize)]
struct MetricsRow<'a> {
    timestamp: DateTime64,
    id: &'a str,
    app: &'a str,
    host: &'a str,
    severity: Severity,
    error_code: Option<&'a str>,
    error_message: Option<&'a str>,
    stats: Map<'a, Cow<'static, str>, u64>,
    info: Map<'a, Cow<'static, str>, String>,
}

pub(crate) async fn metrics_message_handler(
    state: Arc<AppState>,
    messages: Vec<Message<MetricsMessage>>,
) -> Result<(), Exception> {
    // insert first, storing the logs matters more than alerting;
    // a failed insert still alerts, a clickhouse outage must not silence app errors
    let result = insert_to_clickhouse(&state.clickhouse, &messages).await;
    if let Some(service) = &state.alert_service {
        for message in &messages {
            service.process_metrics(&message.payload);
        }
    }
    result
}

async fn insert_to_clickhouse(clickhouse: &ClickHouse, messages: &[Message<MetricsMessage>]) -> Result<(), Exception> {
    let rows: Vec<MetricsRow> = messages.iter().map(|message| to_metrics_row(&message.payload)).collect();
    clickhouse.insert("metrics_rs", &rows).await
}

fn to_metrics_row(payload: &MetricsMessage) -> MetricsRow<'_> {
    MetricsRow {
        timestamp: payload.timestamp.into(),
        id: &payload.id,
        app: &payload.app,
        host: &payload.host,
        severity: payload.severity.into(),
        error_code: payload.error_code.as_deref(),
        error_message: payload.error_message.as_deref(),
        stats: Map(&payload.stats),
        info: Map(&payload.info),
    }
}
