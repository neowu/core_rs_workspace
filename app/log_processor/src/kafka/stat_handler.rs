use framework::exception::Exception;
use framework::time::DateTime;
use framework_clickhouse::ClickHouse;
use framework_kafka::consumer::Message;
use framework_macro::ClickHouseRow;

use crate::alert::Alert;
use crate::alert::AlertService;
use crate::alert::Source;
use crate::alert::severity;
use crate::kafka::LogResult;
use crate::kafka::OptionMap;
use crate::kafka::Stats;
use crate::stat::StatMessage;
use crate::state::AppState;

pub(crate) async fn stat_message_handler(
    state: &AppState,
    messages: Vec<Message<StatMessage>>,
) -> Result<(), Exception> {
    // insert first, storing the logs matters more than alerting;
    // a failed insert still alerts, a clickhouse outage must not silence app errors
    let result = insert_to_clickhouse(&state.clickhouse, &messages).await;
    for message in &messages {
        alert(&state.alert_service, &message.payload);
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

#[derive(ClickHouseRow)]
#[table(name = "stat")]
struct StatRow<'a> {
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
    #[column(name = "error_code")]
    error_code: Option<&'a str>,
    #[column(name = "error_message")]
    error_message: Option<&'a str>,
    #[column(name = "stats")]
    stats: Stats<'a>,
    #[column(name = "info")]
    info: OptionMap<'a, String>,
}

async fn insert_to_clickhouse(clickhouse: &ClickHouse, messages: &[Message<StatMessage>]) -> Result<(), Exception> {
    let stats: Vec<StatRow> = messages.iter().map(|message| to_stat_row(&message.payload)).collect();
    clickhouse.insert(&stats).await
}

fn to_stat_row(payload: &StatMessage) -> StatRow<'_> {
    StatRow {
        timestamp: payload.date,
        id: &payload.id,
        app: &payload.app,
        host: payload.host.as_deref().unwrap_or_default(),
        result: LogResult::parse(&payload.result),
        error_code: payload.error_code.as_deref(),
        error_message: payload.error_message.as_deref(),
        // the stat table has no elapsed of its own, the message is already a bag of numbers
        stats: Stats { elapsed: None, stats: payload.stats.as_ref() },
        info: OptionMap(payload.info.as_ref()),
    }
}
