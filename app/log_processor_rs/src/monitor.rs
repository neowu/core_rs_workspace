use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use framework::appender::MetricsMessage;
use framework::exception::Exception;
use framework::exception::Severity;
use framework::http::HttpClient;
use framework::http::HttpClientConfig;
use framework::log::id_generator;
use framework::schedule::Scheduler;
use framework::time::DateTime;
use framework::time::SignedDuration;
use framework_nats::Client;
use framework_nats::appender::METRICS_SUBJECT;
use framework_nats::producer::Producer;
use serde::Deserialize;

use crate::AppState;
use crate::monitor::es::EsConfig;
use crate::monitor::es::EsMonitor;
use crate::monitor::es::es_monitor_job;
use crate::monitor::kube::KubeConfig;
use crate::monitor::kube::KubeMonitor;
use crate::monitor::kube::kube_monitor_job;
use crate::monitor::nats::NatsConfig;
use crate::monitor::nats::NatsMonitor;
use crate::monitor::nats::nats_monitor_job;

mod es;
mod kube;
mod nats;

// every monitor is optional and stays off when absent
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MonitorConfig {
    // only works within a cluster
    kube: Option<KubeConfig>,
    // key is the app the cluster reports as
    #[serde(default)]
    es: HashMap<String, EsConfig>,
    #[serde(default)]
    nats: HashMap<String, NatsConfig>,
}

/// Watches infrastructure no app reports on. What a monitor finds is published as metrics,
/// to be stored and alerted like the metrics of any other app.
pub(crate) struct Monitor {
    producer: Producer,
    // shared by es and nats monitors, kube has its own for the cluster ca cert
    http_client: HttpClient,
    kube: Option<KubeMonitor>,
    es: Vec<EsMonitor>,
    nats: Vec<NatsMonitor>,
}

impl Monitor {
    pub(crate) fn new(config: MonitorConfig, client: Client) -> Monitor {
        Monitor {
            producer: Producer::new(client),
            http_client: HttpClient::new(HttpClientConfig::default()),
            kube: config.kube.map(KubeMonitor::new),
            es: config.es.into_iter().map(|(app, config)| EsMonitor::new(app, config)).collect(),
            nats: config.nats.into_iter().map(|(app, config)| NatsMonitor::new(app, config)).collect(),
        }
    }

    pub(crate) fn schedule(&self, scheduler: &mut Scheduler<Arc<AppState>>) {
        if self.kube.is_some() {
            scheduler.schedule_fixed_rate("kube_monitor_job", kube_monitor_job, SignedDuration::from_secs(30));
        }
        if !self.es.is_empty() {
            scheduler.schedule_fixed_rate("es_monitor_job", es_monitor_job, SignedDuration::from_secs(10));
        }
        if !self.nats.is_empty() {
            scheduler.schedule_fixed_rate("nats_monitor_job", nats_monitor_job, SignedDuration::from_secs(10));
        }
    }

    async fn publish(&self, message: &MetricsMessage) -> Result<(), Exception> {
        // the log stream is no_ack, there is no ack to wait for
        self.producer.send(&METRICS_SUBJECT, message).await?;
        Ok(())
    }

    // this app logs to console only, a failed monitor has to be published to reach the alert
    async fn publish_failure(&self, app: &str, host: &str, err: &Exception) -> Result<(), Exception> {
        let mut message = metrics_message(app, host, Severity::Error, Some(("FAILED_TO_COLLECT", err.message.clone())));
        message.info.push((Cow::Borrowed("stack_trace"), err.to_string()));
        self.publish(&message).await
    }
}

// error is the error code and message
fn metrics_message(app: &str, host: &str, severity: Severity, error: Option<(&str, String)>) -> MetricsMessage {
    let now = DateTime::now();
    let (error_code, error_message) = error.map(|(code, message)| (code.to_owned(), message)).unzip();
    MetricsMessage {
        id: id_generator::next_id(now.unix_timestamp_millis()).to_string(),
        timestamp: now,
        app: Cow::Owned(app.to_owned()),
        host: Cow::Owned(host.to_owned()),
        severity,
        error_code,
        error_message,
        stats: Vec::new(),
        info: Vec::new(),
    }
}

fn add_stat(message: &mut MetricsMessage, key: &'static str, value: u64) {
    message.stats.push((Cow::Borrowed(key), value));
}

fn ratio(used: u64, max: u64) -> f64 {
    if max == 0 { 0.0 } else { used as f64 / max as f64 }
}

fn check_high_usage(message: &mut MetricsMessage, name: &str, usage: f64, threshold: f64) {
    // a more important resource is already reported
    if usage <= threshold || message.error_code.is_some() {
        return;
    }
    message.severity = Severity::Warn;
    message.error_code = Some(format!("HIGH_{}_USAGE", name.to_ascii_uppercase()));
    message.error_message = Some(format!("{name} usage is too high, usage={:.0}%", usage * 100.0));
}
