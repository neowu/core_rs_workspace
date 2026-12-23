use std::collections::HashMap;

use framework::exception::Exception;
use framework::log::id_generator;
use framework::time::DateTime;
use framework_kafka::producer::Producer;
use serde::Deserialize;

use crate::monitor::api::ApiConfig;
use crate::monitor::api::ApiMonitor;
use crate::stat::STAT_TOPIC;
use crate::stat::StatMessage;

mod api;

// every monitor is optional and stays off when absent
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MonitorConfig {
    api: Option<ApiConfig>,
}

/// Watches what no java app reports on itself. What a monitor finds is published as stat,
/// to be stored and alerted like the stat of any other app.
pub(crate) struct Monitor {
    pub(crate) api: Option<ApiMonitor>,
    producer: Producer,
}

impl Monitor {
    pub(crate) fn new(config: MonitorConfig, kafka_servers: String) -> Monitor {
        Monitor { producer: Producer::new(kafka_servers), api: config.api.map(ApiMonitor::new) }
    }

    async fn publish(&self, message: &StatMessage) -> Result<(), Exception> {
        self.producer.send(&STAT_TOPIC, None, message).await
    }

    // this app logs to console only, a failed monitor has to be published to reach the alert
    async fn publish_failure(&self, app: &str, host: &str, err: &Exception) -> Result<(), Exception> {
        let mut message = stat_message(app, Some(host), "ERROR", "FAILED_TO_COLLECT", err.message.clone());
        message.info = Some(HashMap::from([("stack_trace".to_owned(), err.to_string())]));
        self.publish(&message).await
    }
}

// result is WARN or ERROR, a monitor only publishes what it finds wrong
fn stat_message(app: &str, host: Option<&str>, result: &str, error_code: &str, error_message: String) -> StatMessage {
    let now = DateTime::now();
    StatMessage {
        id: id_generator::next_id(now.unix_timestamp_millis()).to_string(),
        date: now,
        app: app.to_owned(),
        host: host.map(str::to_owned),
        result: result.to_owned(),
        error_code: Some(error_code.to_owned()),
        error_message: Some(error_message),
        stats: None,
        info: None,
    }
}
