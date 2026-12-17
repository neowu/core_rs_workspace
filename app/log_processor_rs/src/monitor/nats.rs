use std::borrow::Cow;
use std::sync::Arc;

use framework::appender::MetricsMessage;
use framework::exception;
use framework::exception::Exception;
use framework::exception::Severity;
use framework::http::HttpClient;
use framework::http::HttpRequest;
use framework::http::Method;
use framework::http::StatusCode;
use framework::json;
use framework::schedule::JobContext;
use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::AppState;
use crate::monitor::Monitor;
use crate::monitor::add_stat;
use crate::monitor::check_high_usage;
use crate::monitor::metrics_message;
use crate::monitor::ratio;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NatsConfig {
    // monitoring uri of every server, e.g. http://nats-0.nats:8222, a server only reports itself
    uris: Vec<String>,
    // thresholds are ratios within 0..=1
    high_cpu_usage_threshold: Option<f64>,
    high_mem_usage_threshold: Option<f64>,
    high_disk_usage_threshold: Option<f64>,
    // messages a consumer has yet to be delivered
    high_consumer_pending_threshold: Option<u64>,
}

pub(crate) struct NatsMonitor {
    app: String,
    uris: Vec<String>,
    thresholds: Thresholds,
}

struct Thresholds {
    cpu: f64,
    mem: f64,
    disk: f64,
    consumer_pending: u64,
}

impl NatsMonitor {
    pub(crate) fn new(app: String, config: NatsConfig) -> NatsMonitor {
        assert!(!config.uris.is_empty(), "nats uris must not be empty, app={app}");
        for uri in &config.uris {
            assert!(!uri.is_empty(), "nats uri must not be empty, app={app}");
        }
        let thresholds = Thresholds {
            cpu: config.high_cpu_usage_threshold.unwrap_or(0.5),
            mem: config.high_mem_usage_threshold.unwrap_or(0.8),
            disk: config.high_disk_usage_threshold.unwrap_or(0.7),
            consumer_pending: config.high_consumer_pending_threshold.unwrap_or(10_000),
        };
        for threshold in [thresholds.cpu, thresholds.mem, thresholds.disk] {
            assert!((0.0..=1.0).contains(&threshold), "nats usage threshold must be within 0..=1, app={app}");
        }
        NatsMonitor { app, uris: config.uris, thresholds }
    }

    async fn collect(&self, monitor: &Monitor, uri: &str) -> Result<(), Exception> {
        let client = &monitor.http_client;
        // refer to https://docs.nats.io/running-a-nats-service/nats_admin/monitoring
        let server: Varz = get(client, format!("{uri}/varz")).await?;
        let jetstream: Jsz = get(client, format!("{uri}/jsz?consumers=true")).await?;
        for message in collect(&self.app, &server, &jetstream, &self.thresholds) {
            monitor.publish(&message).await?;
        }
        Ok(())
    }
}

pub(crate) async fn nats_monitor_job(state: Arc<AppState>, _context: JobContext) -> Result<(), Exception> {
    let monitor = &state.monitor;
    let mut result = Ok(());
    // one server failing must not stop the others from being collected
    for nats in &monitor.nats {
        for uri in &nats.uris {
            if let Err(err) = nats.collect(monitor, uri).await {
                monitor.publish_failure(&nats.app, uri, &err).await?;
                result = Err(err);
            }
        }
    }
    result
}

// one message for the server, one per stream and one per consumer the server hosts
fn collect(app: &str, server: &Varz, jetstream: &Jsz, thresholds: &Thresholds) -> Vec<MetricsMessage> {
    let host = &server.server_name;
    let mut messages = vec![collect_server(app, server, jetstream, thresholds)];
    for stream in jetstream.account_details.iter().flat_map(|account| &account.stream_detail) {
        let mut message = metrics_message(app, host, Severity::Info, None);
        message.info.push((Cow::Borrowed("stream"), stream.name.clone()));
        add_stat(&mut message, "nats_stream_messages", stream.state.messages);
        add_stat(&mut message, "nats_stream_bytes", stream.state.bytes);
        messages.push(message);

        for consumer in &stream.consumer_detail {
            messages.push(collect_consumer(app, host, &stream.name, consumer, thresholds));
        }
    }
    messages
}

fn collect_server(app: &str, server: &Varz, jetstream: &Jsz, thresholds: &Thresholds) -> MetricsMessage {
    let mut message = metrics_message(app, &server.server_name, Severity::Info, None);

    // resources are checked in order of importance, the first one in high usage is the one reported:
    // jetstream rejects publish once the store is full, without max_store in conf the max is the disk free at startup
    let disk_used = jetstream.storage;
    let disk_max = jetstream.config.max_storage;
    add_stat(&mut message, "nats_disk_used", disk_used);
    add_stat(&mut message, "nats_disk_max", disk_max);
    check_high_usage(&mut message, "disk", ratio(disk_used, disk_max), thresholds.disk);

    // nats only knows a memory max if GOMEMLIMIT is set (the helm chart derives it from the pod limit)
    add_stat(&mut message, "nats_mem_used", server.mem);
    if let Some(mem_max) = server.gomemlimit.filter(|limit| *limit < i64::MAX as u64) {
        add_stat(&mut message, "nats_mem_max", mem_max);
        check_high_usage(&mut message, "mem", ratio(server.mem, mem_max), thresholds.mem);
    }

    // nats reports cpu in percent of one core, gomaxprocs is the cores it can use
    let cpu_usage = server.cpu / 100.0 / f64::from(server.gomaxprocs.max(1));
    add_stat(&mut message, "nats_cpu_usage", (cpu_usage * 100.0).round() as u64);
    check_high_usage(&mut message, "cpu", cpu_usage, thresholds.cpu);

    add_stat(&mut message, "nats_connections", server.connections);
    add_stat(&mut message, "nats_subscriptions", server.subscriptions);
    // counters since the server started
    add_stat(&mut message, "nats_slow_consumers", server.slow_consumers);
    add_stat(&mut message, "nats_in_msgs", server.in_msgs);
    add_stat(&mut message, "nats_out_msgs", server.out_msgs);
    add_stat(&mut message, "nats_in_bytes", server.in_bytes);
    add_stat(&mut message, "nats_out_bytes", server.out_bytes);
    add_stat(&mut message, "nats_jetstream_api_errors", jetstream.api.errors);
    message
}

fn collect_consumer(
    app: &str,
    host: &str,
    stream: &str,
    consumer: &Consumer,
    thresholds: &Thresholds,
) -> MetricsMessage {
    let mut message = metrics_message(app, host, Severity::Info, None);
    message.info.push((Cow::Borrowed("stream"), stream.to_owned()));
    message.info.push((Cow::Borrowed("consumer"), consumer.name.clone()));
    add_stat(&mut message, "nats_consumer_pending", consumer.num_pending);
    add_stat(&mut message, "nats_consumer_ack_pending", consumer.num_ack_pending);
    add_stat(&mut message, "nats_consumer_redelivered", consumer.num_redelivered);

    if consumer.num_pending > thresholds.consumer_pending {
        message.severity = Severity::Warn;
        message.error_code = Some("HIGH_CONSUMER_PENDING".to_owned());
        message.error_message = Some(format!(
            "consumer is falling behind, stream={stream}, consumer={}, pending={}",
            consumer.name, consumer.num_pending
        ));
    }
    message
}

async fn get<T: DeserializeOwned>(client: &HttpClient, url: String) -> Result<T, Exception> {
    let response = client.execute(HttpRequest::new(Method::GET, url.clone())?).await?;
    let body = response.text()?;
    if response.status != StatusCode::OK {
        return Err(exception!(
            "failed to call nats monitoring api, url={url}, status={}, response={body}",
            response.status.as_str()
        ));
    }
    json::from_json(body)
}

// only the fields used
#[derive(Debug, Deserialize)]
struct Varz {
    server_name: String,
    // rss in bytes
    mem: u64,
    gomaxprocs: u32,
    // i64::MAX if not set, absent before 2.10
    gomemlimit: Option<u64>,
    cpu: f64,
    connections: u64,
    subscriptions: u64,
    slow_consumers: u64,
    in_msgs: u64,
    out_msgs: u64,
    in_bytes: u64,
    out_bytes: u64,
}

#[derive(Debug, Deserialize)]
struct Jsz {
    config: JetStreamConfig,
    storage: u64,
    api: Api,
    // nats leaves out the lists that are empty
    #[serde(default)]
    account_details: Vec<Account>,
}

#[derive(Debug, Deserialize)]
struct JetStreamConfig {
    max_storage: u64,
}

#[derive(Debug, Deserialize)]
struct Api {
    errors: u64,
}

#[derive(Debug, Deserialize)]
struct Account {
    #[serde(default)]
    stream_detail: Vec<Stream>,
}

#[derive(Debug, Deserialize)]
struct Stream {
    name: String,
    state: StreamState,
    #[serde(default)]
    consumer_detail: Vec<Consumer>,
}

#[derive(Debug, Deserialize)]
struct StreamState {
    messages: u64,
    bytes: u64,
}

#[derive(Debug, Deserialize)]
struct Consumer {
    name: String,
    num_pending: u64,
    num_ack_pending: u64,
    num_redelivered: u64,
}

#[cfg(test)]
mod tests {
    use framework::appender::MetricsMessage;
    use framework::exception::Severity;
    use framework::json::from_json;

    use super::Jsz;
    use super::Thresholds;
    use super::Varz;
    use super::collect;

    const THRESHOLDS: Thresholds = Thresholds { cpu: 0.5, mem: 0.8, disk: 0.7, consumer_pending: 10_000 };

    // trimmed from nats-server 2.15
    const VARZ: &str = r#"{
        "server_id": "NACDVKFBUW4C4XA24OOT6L4MDP56MW76J5RJDFXG7HLABSB46DCMWCOW",
        "server_name": "nats-0",
        "version": "2.15.3",
        "max_connections": 65536,
        "max_payload": 2097152,
        "mem": 419430400,
        "cores": 16,
        "gomaxprocs": 2,
        "gomemlimit": 1073741824,
        "cpu": 30.5,
        "connections": 12,
        "total_connections": 109,
        "in_msgs": 74148,
        "out_msgs": 68863,
        "in_bytes": 946267,
        "out_bytes": 48934496,
        "slow_consumers": 1,
        "subscriptions": 123
    }"#;

    const JSZ: &str = r#"{
        "server_id": "NACDVKFBUW4C4XA24OOT6L4MDP56MW76J5RJDFXG7HLABSB46DCMWCOW",
        "config": {"max_memory": 12884901888, "max_storage": 107374182400, "store_dir": "/data/jetstream"},
        "memory": 0,
        "storage": 10737418240,
        "reserved_memory": 0,
        "reserved_storage": 0,
        "accounts": 1,
        "ha_assets": 0,
        "api": {"level": 1, "total": 120, "errors": 3},
        "streams": 1,
        "consumers": 2,
        "messages": 5000,
        "bytes": 10737418240,
        "account_details": [
            {
                "name": "$G",
                "id": "$G",
                "stream_detail": [
                    {
                        "name": "log",
                        "state": {"messages": 5000, "bytes": 10737418240, "first_seq": 1, "last_seq": 5000, "consumer_count": 2},
                        "consumer_detail": [
                            {
                                "stream_name": "log",
                                "name": "log_processor_action",
                                "delivered": {"consumer_seq": 4000, "stream_seq": 4990},
                                "num_ack_pending": 10,
                                "num_redelivered": 2,
                                "num_waiting": 1,
                                "num_pending": 20
                            },
                            {
                                "stream_name": "log",
                                "name": "log_processor_metrics",
                                "num_ack_pending": 0,
                                "num_redelivered": 0,
                                "num_waiting": 1,
                                "num_pending": 0
                            }
                        ]
                    }
                ]
            }
        ]
    }"#;

    fn varz() -> Varz {
        from_json(VARZ).unwrap()
    }

    fn jsz() -> Jsz {
        from_json(JSZ).unwrap()
    }

    fn stat(message: &MetricsMessage, key: &str) -> Option<u64> {
        message.stats.iter().find(|(name, _)| name == key).map(|(_, value)| *value)
    }

    fn info<'a>(message: &'a MetricsMessage, key: &str) -> Option<&'a str> {
        message.info.iter().find(|(name, _)| name == key).map(|(_, value)| value.as_str())
    }

    #[test]
    fn collect_server() {
        let messages = collect("nats", &varz(), &jsz(), &THRESHOLDS);
        assert_eq!(messages.len(), 4);

        let message = &messages[0];
        assert_eq!(message.app, "nats");
        assert_eq!(message.host, "nats-0");
        assert_eq!(message.severity, Severity::Info);
        assert_eq!(message.error_code, None);
        assert_eq!(stat(message, "nats_disk_used"), Some(10 * 1024 * 1024 * 1024));
        assert_eq!(stat(message, "nats_disk_max"), Some(100 * 1024 * 1024 * 1024));
        assert_eq!(stat(message, "nats_mem_used"), Some(400 * 1024 * 1024));
        assert_eq!(stat(message, "nats_mem_max"), Some(1024 * 1024 * 1024));
        // 30.5% of one core out of 2
        assert_eq!(stat(message, "nats_cpu_usage"), Some(15));
        assert_eq!(stat(message, "nats_connections"), Some(12));
        assert_eq!(stat(message, "nats_slow_consumers"), Some(1));
        assert_eq!(stat(message, "nats_jetstream_api_errors"), Some(3));
    }

    #[test]
    fn collect_stream_and_consumers() {
        let messages = collect("nats", &varz(), &jsz(), &THRESHOLDS);

        let stream = &messages[1];
        assert_eq!(stream.host, "nats-0");
        assert_eq!(info(stream, "stream"), Some("log"));
        assert_eq!(info(stream, "consumer"), None);
        assert_eq!(stat(stream, "nats_stream_messages"), Some(5000));
        assert_eq!(stat(stream, "nats_stream_bytes"), Some(10 * 1024 * 1024 * 1024));

        let consumer = &messages[2];
        assert_eq!(info(consumer, "stream"), Some("log"));
        assert_eq!(info(consumer, "consumer"), Some("log_processor_action"));
        assert_eq!(consumer.severity, Severity::Info);
        assert_eq!(stat(consumer, "nats_consumer_pending"), Some(20));
        assert_eq!(stat(consumer, "nats_consumer_ack_pending"), Some(10));
        assert_eq!(stat(consumer, "nats_consumer_redelivered"), Some(2));
        assert_eq!(info(&messages[3], "consumer"), Some("log_processor_metrics"));
    }

    #[test]
    fn high_usage() {
        let mut varz = varz();
        varz.cpu = 160.0;

        let messages = collect("nats", &varz, &jsz(), &THRESHOLDS);
        assert_eq!(messages[0].severity, Severity::Warn);
        assert_eq!(messages[0].error_code.as_deref(), Some("HIGH_CPU_USAGE"));
        assert_eq!(messages[0].error_message.as_deref(), Some("cpu usage is too high, usage=80%"));
    }

    #[test]
    fn disk_is_reported_before_mem() {
        let mut varz = varz();
        varz.mem = 1000 * 1024 * 1024;
        let mut jsz = jsz();
        jsz.storage = jsz.config.max_storage / 10 * 9;

        let messages = collect("nats", &varz, &jsz, &THRESHOLDS);
        assert_eq!(messages[0].error_code.as_deref(), Some("HIGH_DISK_USAGE"));

        let messages = collect("nats", &varz, &self::jsz(), &THRESHOLDS);
        assert_eq!(messages[0].error_code.as_deref(), Some("HIGH_MEM_USAGE"));
        assert_eq!(messages[0].error_message.as_deref(), Some("mem usage is too high, usage=98%"));
    }

    #[test]
    fn mem_is_not_checked_without_limit() {
        let mut varz = varz();
        varz.mem = 64 * 1024 * 1024 * 1024;
        varz.gomemlimit = Some(i64::MAX as u64);

        let messages = collect("nats", &varz, &jsz(), &THRESHOLDS);
        assert_eq!(messages[0].error_code, None);
        assert_eq!(stat(&messages[0], "nats_mem_max"), None);
    }

    #[test]
    fn high_consumer_pending() {
        let mut jsz = jsz();
        jsz.account_details[0].stream_detail[0].consumer_detail[0].num_pending = 250_000;

        let messages = collect("nats", &varz(), &jsz, &THRESHOLDS);
        assert_eq!(messages[2].severity, Severity::Warn);
        assert_eq!(messages[2].error_code.as_deref(), Some("HIGH_CONSUMER_PENDING"));
        assert_eq!(
            messages[2].error_message.as_deref(),
            Some("consumer is falling behind, stream=log, consumer=log_processor_action, pending=250000")
        );
        assert_eq!(messages[3].severity, Severity::Info);
    }

    #[test]
    fn parse_without_streams() {
        let jsz: Jsz = from_json(
            r#"{"config": {"max_memory": 0, "max_storage": 1024}, "storage": 0, "api": {"total": 0, "errors": 0}}"#,
        )
        .unwrap();
        assert_eq!(collect("nats", &varz(), &jsz, &THRESHOLDS).len(), 1);
    }
}
