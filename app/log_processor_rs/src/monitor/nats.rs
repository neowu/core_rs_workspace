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
}

impl NatsMonitor {
    pub(crate) fn new(app: String, config: NatsConfig) -> NatsMonitor {
        assert!(!config.uris.is_empty(), "nats uris must not be empty, app={app}");
        for uri in &config.uris {
            assert!(!host(uri).is_empty(), "nats uri must have a host, app={app}, uri={uri}");
        }
        let thresholds = Thresholds {
            cpu: config.high_cpu_usage_threshold.unwrap_or(0.5),
            mem: config.high_mem_usage_threshold.unwrap_or(0.8),
            disk: config.high_disk_usage_threshold.unwrap_or(0.7),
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
        let jetstream: Jsz = get(client, format!("{uri}/jsz")).await?;
        monitor.publish(&collect(&self.app, host(uri), &server, &jetstream, &self.thresholds)).await
    }
}

pub(crate) async fn nats_monitor_job(state: Arc<AppState>, _context: JobContext) -> Result<(), Exception> {
    let monitor = &state.monitor;
    let mut result = Ok(());
    // one server failing must not stop the others from being collected
    for nats in &monitor.nats {
        for uri in &nats.uris {
            if let Err(err) = nats.collect(monitor, uri).await {
                monitor.publish_failure(&nats.app, host(uri), &err).await?;
                result = Err(err);
            }
        }
    }
    result
}

// the host of the monitoring uri, e.g. nats-0.nats of http://nats-0.nats:8222, identifies the server:
// its server_name is whatever the conf sets, and the server id by default
fn host(uri: &str) -> &str {
    let authority = uri.split_once("://").map_or(uri, |(_, authority)| authority);
    let authority = authority.split_once('/').map_or(authority, |(authority, _)| authority);
    match authority.rsplit_once(':') {
        Some((host, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => host,
        _ => authority,
    }
}

// one message per server: streams and consumers are left to the apps, which record what they publish
// and consume (nats_write_messages, nats_read_messages, nats_consumer_lag) in their own actions
fn collect(app: &str, host: &str, server: &Varz, jetstream: &Jsz, thresholds: &Thresholds) -> MetricsMessage {
    let mut message = metrics_message(app, host, Severity::Info, None);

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
}

#[derive(Debug, Deserialize)]
struct JetStreamConfig {
    max_storage: u64,
}

#[derive(Debug, Deserialize)]
struct Api {
    errors: u64,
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
    use super::host;

    const THRESHOLDS: Thresholds = Thresholds { cpu: 0.5, mem: 0.8, disk: 0.7 };

    // trimmed from nats-server 2.15
    const VARZ: &str = r#"{
        "server_id": "NACDVKFBUW4C4XA24OOT6L4MDP56MW76J5RJDFXG7HLABSB46DCMWCOW",
        "server_name": "nats",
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
        "bytes": 10737418240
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

    #[test]
    fn host_of_uri() {
        assert_eq!(host("http://nats-0.nats:8222"), "nats-0.nats");
        assert_eq!(host("https://nats.test/"), "nats.test");
        assert_eq!(host("http://10.0.0.1:8222"), "10.0.0.1");
        assert_eq!(host("http://[::1]:8222"), "[::1]");
        assert_eq!(host("http://[::1]"), "[::1]");
        assert_eq!(host("http://:8222"), "");
        assert_eq!(host(""), "");
    }

    #[test]
    fn collect_server() {
        let message = collect("nats", "nats-0.nats", &varz(), &jsz(), &THRESHOLDS);
        assert_eq!(message.app, "nats");
        assert_eq!(message.host, "nats-0.nats");
        assert_eq!(message.severity, Severity::Info);
        assert_eq!(message.error_code, None);
        assert!(message.info.is_empty());
        assert_eq!(stat(&message, "nats_disk_used"), Some(10 * 1024 * 1024 * 1024));
        assert_eq!(stat(&message, "nats_disk_max"), Some(100 * 1024 * 1024 * 1024));
        assert_eq!(stat(&message, "nats_mem_used"), Some(400 * 1024 * 1024));
        assert_eq!(stat(&message, "nats_mem_max"), Some(1024 * 1024 * 1024));
        // 30.5% of one core out of 2
        assert_eq!(stat(&message, "nats_cpu_usage"), Some(15));
        assert_eq!(stat(&message, "nats_connections"), Some(12));
        assert_eq!(stat(&message, "nats_slow_consumers"), Some(1));
        assert_eq!(stat(&message, "nats_jetstream_api_errors"), Some(3));
    }

    #[test]
    fn high_usage() {
        let mut varz = varz();
        varz.cpu = 160.0;

        let message = collect("nats", "nats-0.nats", &varz, &jsz(), &THRESHOLDS);
        assert_eq!(message.severity, Severity::Warn);
        assert_eq!(message.error_code.as_deref(), Some("HIGH_CPU_USAGE"));
        assert_eq!(message.error_message.as_deref(), Some("cpu usage is too high, usage=80%"));
    }

    #[test]
    fn disk_is_reported_before_mem() {
        let mut varz = varz();
        varz.mem = 1000 * 1024 * 1024;
        let mut jsz = jsz();
        jsz.storage = jsz.config.max_storage / 10 * 9;

        let message = collect("nats", "nats-0.nats", &varz, &jsz, &THRESHOLDS);
        assert_eq!(message.error_code.as_deref(), Some("HIGH_DISK_USAGE"));

        let message = collect("nats", "nats-0.nats", &varz, &self::jsz(), &THRESHOLDS);
        assert_eq!(message.error_code.as_deref(), Some("HIGH_MEM_USAGE"));
        assert_eq!(message.error_message.as_deref(), Some("mem usage is too high, usage=98%"));
    }

    #[test]
    fn mem_is_not_checked_without_limit() {
        let mut varz = varz();
        varz.mem = 64 * 1024 * 1024 * 1024;
        varz.gomemlimit = Some(i64::MAX as u64);

        let message = collect("nats", "nats-0.nats", &varz, &jsz(), &THRESHOLDS);
        assert_eq!(message.error_code, None);
        assert_eq!(stat(&message, "nats_mem_max"), None);
    }
}
