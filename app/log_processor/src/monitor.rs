use std::collections::HashMap;
use std::sync::Arc;

use framework::exception::Exception;
use framework::log::id_generator;
use framework::schedule::Scheduler;
use framework::time::DateTime;
use framework::time::SignedDuration;
use framework_kafka::producer::Producer;
use serde::Deserialize;

use crate::AppState;
use crate::kafka::stat_handler::STAT_TOPIC;
use crate::kafka::stat_handler::StatMessage;
use crate::monitor::api::ApiConfig;
use crate::monitor::api::ApiMonitor;
use crate::monitor::api::api_monitor_job;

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
    producer: Producer,
    api: Option<ApiMonitor>,
}

impl Monitor {
    pub(crate) fn new(config: MonitorConfig, kafka_uri: String) -> Monitor {
        Monitor { producer: Producer::new(kafka_uri), api: config.api.map(ApiMonitor::new) }
    }

    pub(crate) fn schedule(&self, scheduler: &mut Scheduler<Arc<AppState>>) {
        if self.api.is_some() {
            // apis only change with a deployment, no need to check often
            scheduler.schedule_fixed_rate("api_monitor_job", api_monitor_job, SignedDuration::from_mins(10));
        }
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
