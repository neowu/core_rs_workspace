use std::collections::HashMap;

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

use crate::AppState;
use crate::monitor::Monitor;
use crate::monitor::add_stat;
use crate::monitor::check_high_usage;
use crate::monitor::metrics_message;
use crate::monitor::ratio;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EsConfig {
    // any one node of the cluster, e.g. http://es-0.es:9200
    url: String,
    // thresholds are ratios within 0..=1
    high_cpu_usage_threshold: Option<f64>,
    high_heap_usage_threshold: Option<f64>,
    high_disk_usage_threshold: Option<f64>,
}

pub(crate) struct EsMonitor {
    app: String,
    url: String,
    thresholds: Thresholds,
}

struct Thresholds {
    cpu: f64,
    heap: f64,
    disk: f64,
}

impl EsMonitor {
    pub(crate) fn new(app: String, config: EsConfig) -> EsMonitor {
        assert!(!config.url.is_empty(), "es url must not be empty, app={app}");
        let thresholds = Thresholds {
            cpu: config.high_cpu_usage_threshold.unwrap_or(0.5),
            // with the default setting es generally does full gc at 75%
            heap: config.high_heap_usage_threshold.unwrap_or(0.8),
            disk: config.high_disk_usage_threshold.unwrap_or(0.7),
        };
        for threshold in [thresholds.cpu, thresholds.heap, thresholds.disk] {
            assert!((0.0..=1.0).contains(&threshold), "es usage threshold must be within 0..=1, app={app}");
        }
        EsMonitor { app, url: config.url, thresholds }
    }

    async fn collect(&self, monitor: &Monitor) -> Result<(), Exception> {
        let stats = node_stats(&monitor.http_client, &self.url).await?;
        for node in stats.nodes.values() {
            monitor.publish(&collect(&self.app, node, &self.thresholds)).await?;
        }
        Ok(())
    }
}

pub(crate) async fn es_monitor_job(state: &AppState, _context: JobContext) -> Result<(), Exception> {
    let monitor = &state.monitor;
    let mut result = Ok(());
    // one cluster failing must not stop the others from being collected
    for es in &monitor.es {
        if let Err(err) = es.collect(monitor).await {
            monitor.publish_failure(&es.app, &es.url, &err).await?;
            result = Err(err);
        }
    }
    result
}

fn collect(app: &str, node: &Node, thresholds: &Thresholds) -> MetricsMessage {
    let mut message = metrics_message(app, &node.name, Severity::Info, None);

    // resources are checked in order of importance, the first one in high usage is the one reported:
    // a full disk needs to be expanded immediately
    let disk_max = node.fs.total.total_in_bytes;
    let disk_used = disk_max.saturating_sub(node.fs.total.free_in_bytes);
    add_stat(&mut message, "es_disk_used", disk_used);
    add_stat(&mut message, "es_disk_max", disk_max);
    check_high_usage(&mut message, "disk", ratio(disk_used, disk_max), thresholds.disk);

    // es reports the cpu load of the host, not of the process, it is only accurate with a cpu limit in kube
    let cpu_percent = node.os.cpu.percent;
    add_stat(&mut message, "es_cpu_usage", cpu_percent);
    check_high_usage(&mut message, "cpu", ratio(cpu_percent, 100), thresholds.cpu);

    let heap_used = node.jvm.mem.heap_used_in_bytes;
    let heap_max = node.jvm.mem.heap_max_in_bytes;
    add_stat(&mut message, "es_heap_used", heap_used);
    add_stat(&mut message, "es_heap_max", heap_max);
    check_high_usage(&mut message, "heap", ratio(heap_used, heap_max), thresholds.heap);
    add_stat(&mut message, "es_non_heap_used", node.jvm.mem.non_heap_used_in_bytes);

    add_stat(&mut message, "es_docs", node.indices.docs.count);
    message
}

// refer to https://www.elastic.co/guide/en/elasticsearch/reference/current/cluster-nodes-stats.html
async fn node_stats(client: &HttpClient, url: &str) -> Result<NodeStats, Exception> {
    let request = HttpRequest::new(
        Method::GET,
        format!(
            "{url}/_nodes/stats?metric=indices,jvm,fs,os&filter_path=_nodes,nodes.*.name,nodes.*.indices.docs,nodes.*.jvm.mem,nodes.*.fs.total,nodes.*.os.cpu.percent"
        ),
    )?;
    let response = client.execute(request).await?;
    let body = response.text()?;
    if response.status != StatusCode::OK {
        return Err(exception!(
            "failed to call elasticsearch node stats api, status={}, response={body}",
            response.status.as_str()
        ));
    }
    parse_response(body)
}

fn parse_response(body: &str) -> Result<NodeStats, Exception> {
    let stats: NodeStats = json::from_json(body)?;
    // es answers 200 even if some nodes failed, those are left out of nodes
    if stats.summary.failed > 0 {
        return Err(exception!("failed to call elasticsearch node stats api, response={body}"));
    }
    Ok(stats)
}

// only the fields selected by filter_path
#[derive(Debug, Deserialize)]
struct NodeStats {
    #[serde(rename = "_nodes")]
    summary: Summary,
    // key is the node id
    nodes: HashMap<String, Node>,
}

#[derive(Debug, Deserialize)]
struct Summary {
    failed: u32,
}

#[derive(Debug, Deserialize)]
struct Node {
    name: String,
    indices: Indices,
    jvm: Jvm,
    fs: Fs,
    os: Os,
}

#[derive(Debug, Deserialize)]
struct Indices {
    docs: Docs,
}

#[derive(Debug, Deserialize)]
struct Docs {
    count: u64,
}

#[derive(Debug, Deserialize)]
struct Jvm {
    mem: Mem,
}

#[derive(Debug, Deserialize)]
struct Mem {
    heap_used_in_bytes: u64,
    heap_max_in_bytes: u64,
    non_heap_used_in_bytes: u64,
}

#[derive(Debug, Deserialize)]
struct Fs {
    total: FsTotal,
}

#[derive(Debug, Deserialize)]
struct FsTotal {
    total_in_bytes: u64,
    free_in_bytes: u64,
}

#[derive(Debug, Deserialize)]
struct Os {
    cpu: Cpu,
}

#[derive(Debug, Deserialize)]
struct Cpu {
    percent: u64,
}

#[cfg(test)]
mod tests {
    use framework::appender::MetricsMessage;
    use framework::exception::Severity;
    use framework::json::from_json;

    use super::Node;
    use super::Thresholds;
    use super::collect;
    use super::parse_response;

    const THRESHOLDS: Thresholds = Thresholds { cpu: 0.5, heap: 0.8, disk: 0.7 };

    fn node() -> Node {
        from_json(
            r#"{
                "name": "es-0",
                "indices": {"docs": {"count": 49029079}},
                "jvm": {
                    "mem": {
                        "heap_used_in_bytes": 660534272,
                        "heap_max_in_bytes": 2147483648,
                        "non_heap_used_in_bytes": 125361912
                    }
                },
                "fs": {"total": {"total_in_bytes": 105152176128, "free_in_bytes": 89146642432}},
                "os": {"cpu": {"percent": 3}}
            }"#,
        )
        .unwrap()
    }

    fn stat(message: &MetricsMessage, key: &str) -> Option<u64> {
        message.stats.iter().find(|(name, _)| name == key).map(|(_, value)| *value)
    }

    #[test]
    fn collect_stats() {
        let message = collect("es", &node(), &THRESHOLDS);

        assert_eq!(message.app, "es");
        assert_eq!(message.host, "es-0");
        assert_eq!(message.severity, Severity::Info);
        assert_eq!(message.error_code, None);
        assert_eq!(stat(&message, "es_docs"), Some(49_029_079));
        assert_eq!(stat(&message, "es_cpu_usage"), Some(3));
        assert_eq!(stat(&message, "es_disk_max"), Some(105_152_176_128));
        assert_eq!(stat(&message, "es_disk_used"), Some(105_152_176_128 - 89_146_642_432));
        assert_eq!(stat(&message, "es_heap_used"), Some(660_534_272));
        assert_eq!(stat(&message, "es_heap_max"), Some(2 * 1024 * 1024 * 1024));
        assert_eq!(stat(&message, "es_non_heap_used"), Some(125_361_912));
    }

    #[test]
    fn high_usage() {
        let mut node = node();
        node.os.cpu.percent = 80;

        let message = collect("es", &node, &THRESHOLDS);
        assert_eq!(message.severity, Severity::Warn);
        assert_eq!(message.error_code.as_deref(), Some("HIGH_CPU_USAGE"));
        assert_eq!(message.error_message.as_deref(), Some("cpu usage is too high, usage=80%"));
    }

    #[test]
    fn disk_is_reported_before_cpu() {
        let mut node = node();
        node.os.cpu.percent = 80;
        node.fs.total.free_in_bytes = node.fs.total.total_in_bytes / 10;

        let message = collect("es", &node, &THRESHOLDS);
        assert_eq!(message.error_code.as_deref(), Some("HIGH_DISK_USAGE"));
        assert_eq!(message.error_message.as_deref(), Some("disk usage is too high, usage=90%"));
    }

    const STATS: &str = r#"{
        "_nodes": {"total": 1, "successful": 1, "failed": 0},
        "nodes": {
            "lwOM4R6MQTOinxEVW1antA": {
                "name": "es-0",
                "indices": {"docs": {"count": 49029079, "deleted": 534395}},
                "jvm": {
                    "mem": {
                        "heap_used_in_bytes": 660534272,
                        "heap_used_percent": 30,
                        "heap_max_in_bytes": 2147483648,
                        "non_heap_used_in_bytes": 125361912
                    },
                    "gc": {
                        "collectors": {
                            "young": {"collection_count": 5005, "collection_time_in_millis": 261490},
                            "old": {"collection_count": 0, "collection_time_in_millis": 0}
                        }
                    }
                },
                "fs": {"total": {"total_in_bytes": 105152176128, "free_in_bytes": 89146642432}},
                "os": {"cpu": {"percent": 3}}
            }
        }
    }"#;

    #[test]
    fn parse() {
        let stats = parse_response(STATS).unwrap();
        let node = &stats.nodes["lwOM4R6MQTOinxEVW1antA"];
        assert_eq!(node.name, "es-0");
        assert_eq!(node.indices.docs.count, 49_029_079);
    }

    #[test]
    fn parse_with_failed_node() {
        let result = parse_response(
            r#"{
                "_nodes": {
                    "total": 1, "successful": 0, "failed": 1,
                    "failures": [{"type": "failed_node_exception", "reason": "Failed node [w5q6h5eWQDi90vVj5A9Iew]"}]
                },
                "cluster_name": "log",
                "nodes": {}
            }"#,
        );
        let err = result.unwrap_err();
        assert!(err.message.starts_with("failed to call elasticsearch node stats api"), "{}", err.message);
    }
}
