use std::borrow::Cow;

use framework::appender::MetricsMessage;
use framework::exception::Exception;
use framework::time::DateTime;
use framework_clickhouse::ClickHouse;
use framework_nats::consumer::Message;
use serde::Serialize;

use crate::nats::Severity;
use crate::state::AppState;

// borrows from the message, same as ActionRow
#[derive(Serialize)]
struct MetricsRow<'a> {
    timestamp: DateTime,
    id: &'a str,
    app: &'a str,
    host: &'a str,
    severity: Severity,
    error_code: Option<&'a str>,
    error_message: Option<&'a str>,
    // ordered pairs are written the same as a map
    stats: &'a [(Cow<'static, str>, u64)],
    info: &'a [(Cow<'static, str>, String)],
}

pub(crate) async fn metrics_message_handler(
    state: &AppState,
    messages: Vec<Message<MetricsMessage>>,
) -> Result<(), Exception> {
    // insert first, storing the logs matters more than alerting;
    // a failed insert still alerts, a clickhouse outage must not silence app errors
    let result = insert_to_clickhouse(&state.clickhouse, &messages).await;
    for message in &messages {
        state.alert_service.process_metrics(&message.payload);
    }
    result
}

async fn insert_to_clickhouse(clickhouse: &ClickHouse, messages: &[Message<MetricsMessage>]) -> Result<(), Exception> {
    let rows: Vec<MetricsRow> = messages.iter().map(|message| to_metrics_row(&message.payload)).collect();
    clickhouse.insert("metrics_rs", &rows).await
}

fn to_metrics_row(payload: &MetricsMessage) -> MetricsRow<'_> {
    MetricsRow {
        timestamp: payload.timestamp,
        id: &payload.id,
        app: &payload.app,
        host: &payload.host,
        severity: payload.severity.into(),
        error_code: payload.error_code.as_deref(),
        error_message: payload.error_message.as_deref(),
        stats: &payload.stats,
        info: &payload.info,
    }
}
