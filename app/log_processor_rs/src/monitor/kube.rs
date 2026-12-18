use std::borrow::Cow;
use std::collections::HashMap;
use std::fs;
use std::time::Duration;

use framework::exception;
use framework::exception::Exception;
use framework::exception::Severity;
use framework::http::APPLICATION_JSON;
use framework::http::CertificateDer;
use framework::http::HttpClient;
use framework::http::HttpClientConfig;
use framework::http::HttpRequest;
use framework::http::Method;
use framework::http::PemObject as _;
use framework::http::RetryConfig;
use framework::http::StatusCode;
use framework::http::header;
use framework::json;
use framework::schedule::JobContext;
use framework::system;
use framework::time::DateTime;
use serde::Deserialize;
use serde::Serialize;
use tokio::fs::read_to_string;

use crate::AppState;
use crate::monitor::Monitor;
use crate::monitor::metrics_message;

// a pod gets this long to become ready, be scheduled or finish deletion before it alerts
const GRACE_PERIOD_SECS: i64 = 300;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct KubeConfig {
    namespaces: Vec<String>,
}

pub(crate) struct KubeMonitor {
    client: KubeClient,
    namespaces: Vec<String>,
}

impl KubeMonitor {
    pub(crate) fn new(config: KubeConfig) -> KubeMonitor {
        assert!(!config.namespaces.is_empty(), "kube namespaces must not be empty");
        KubeMonitor { client: KubeClient::new(), namespaces: config.namespaces }
    }

    async fn check_pods(&self, monitor: &Monitor) -> Result<(), Exception> {
        let now = DateTime::now();
        for namespace in &self.namespaces {
            let pods = self.client.list_pods(namespace).await?;
            for pod in &pods.items {
                if let Some(error_message) = check(pod, now) {
                    let name = &pod.metadata.name;
                    let app = pod.metadata.labels.as_ref().and_then(|labels| labels.get("app")).unwrap_or(name);
                    let mut message = metrics_message(app, name, Severity::Error, Some(("POD_FAILURE", error_message)));
                    message.info.push((Cow::Borrowed("pod"), json::to_json(pod)?));
                    monitor.publish(&message).await?;
                }
            }
        }
        Ok(())
    }
}

pub(crate) async fn kube_monitor_job(state: &AppState, _context: JobContext) -> Result<(), Exception> {
    let monitor = &state.monitor;
    let kube = monitor.kube.as_ref().expect("job is only scheduled with kube config");

    let Err(err) = kube.check_pods(monitor).await else { return Ok(()) };
    let host = system::host().expect("system is created before the job runs");
    monitor.publish_failure(env!("CARGO_PKG_NAME"), host, &err).await?;
    Err(err)
}

/// Returns the error message if the pod is in a failure state.
fn check(pod: &Pod, now: DateTime) -> Option<String> {
    if let Some(deletion_time) = pod.metadata.deletion_timestamp {
        let elapsed = now - deletion_time;
        return (elapsed.as_secs() >= GRACE_PERIOD_SECS)
            .then(|| format!("pod is still in deletion, elapsed={elapsed:?}"));
    }

    let statuses = pod.status.container_statuses.as_deref().unwrap_or_default();
    match pod.status.phase.as_deref() {
        // terminated
        Some("Succeeded") => return None,
        Some(phase @ ("Failed" | "Unknown")) => return Some(format!("unexpected pod phase, phase={phase}")),
        Some("Pending") => {
            for status in statuses {
                if let Some(waiting) = waiting(status, "ImagePullBackOff") {
                    return Some(format!("ImagePullBackOff: {}", waiting.message.as_deref().unwrap_or_default()));
                }
            }
            // unschedulable pod
            for condition in pod.status.conditions.as_deref().unwrap_or_default() {
                if condition.kind == "PodScheduled"
                    && condition.status == "False"
                    && let Some(transition_time) = condition.last_transition_time
                    && (now - transition_time).as_secs() >= GRACE_PERIOD_SECS
                {
                    return Some(format!(
                        "{}: {}",
                        condition.reason.as_deref().unwrap_or_default(),
                        condition.message.as_deref().unwrap_or_default()
                    ));
                }
            }
        }
        Some("Running") => {
            let mut ready = true;
            for status in statuses {
                if let Some(waiting) = waiting(status, "CrashLoopBackOff") {
                    return Some(format!("CrashLoopBackOff: {}", waiting.message.as_deref().unwrap_or_default()));
                }
                if status.ready == Some(true) {
                    continue;
                }
                if let Some(terminated) = status.last_state.as_ref().and_then(|state| state.terminated.as_ref()) {
                    return Some(format!(
                        "pod was terminated, reason={}, exit_code={}",
                        terminated.reason.as_deref().unwrap_or_default(),
                        terminated.exit_code
                    ));
                }
                ready = false;
            }
            if ready {
                return None;
            }
        }
        _ => {}
    }

    // start time is not populated yet if the pod is just created
    let start_time = pod.status.start_time.or(pod.metadata.creation_timestamp)?;
    let elapsed = now - start_time;
    // either took long to be ready after start, or the readiness check failed in the middle of the run
    (elapsed.as_secs() >= GRACE_PERIOD_SECS).then(|| format!("pod is not in ready state, uptime={elapsed:?}"))
}

fn waiting<'a>(status: &'a ContainerStatus, reason: &str) -> Option<&'a ContainerStateWaiting> {
    let waiting = status.state.as_ref()?.waiting.as_ref()?;
    (waiting.reason.as_deref() == Some(reason)).then_some(waiting)
}

const CA_CERT_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
const TOKEN_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";

struct KubeClient {
    client: HttpClient,
}

impl KubeClient {
    // only supports pod service account auth within the cluster
    fn new() -> KubeClient {
        let pem = fs::read(CA_CERT_PATH)
            .unwrap_or_else(|err| panic!("failed to read kube ca cert, path={CA_CERT_PATH}, error={err}"));
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&pem)
            .collect::<Result<_, _>>()
            .unwrap_or_else(|err| panic!("failed to parse kube ca cert, path={CA_CERT_PATH}, error={err}"));
        assert!(!certs.is_empty(), "kube ca cert must not be empty, path={CA_CERT_PATH}");

        let config = HttpClientConfig {
            accept_certs: Some(certs),
            retry: RetryConfig { max_attempts: 3, interval: Duration::from_millis(500) },
            ..HttpClientConfig::default()
        };
        KubeClient { client: HttpClient::new(config) }
    }

    async fn list_pods(&self, namespace: &str) -> Result<PodList, Exception> {
        // kube rotates the projected token, so it is read on every call rather than cached
        let token = read_to_string(TOKEN_PATH).await?;

        let url = format!("https://kubernetes.default.svc/api/v1/namespaces/{namespace}/pods");
        let mut request = HttpRequest::new(Method::GET, url)?;
        request.header(header::AUTHORIZATION, &format!("Bearer {}", token.trim()))?;
        request.headers.insert(header::ACCEPT, APPLICATION_JSON);

        let response = self.client.execute(request).await?;
        let body = response.text()?;
        if response.status != StatusCode::OK {
            return Err(exception!(
                "failed to call kube api server, status={}, response={body}",
                response.status.as_str()
            ));
        }
        json::from_json(body)
    }
}

// refer to https://kubernetes.io/docs/reference/kubernetes-api/workload-resources/pod-v1/
// only the fields worth checking or showing in the alert, everything kube may omit or null is an Option
#[derive(Debug, Deserialize)]
struct PodList {
    items: Vec<Pod>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Pod {
    metadata: ObjectMeta,
    status: PodStatus,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ObjectMeta {
    namespace: Option<String>,
    name: String,
    creation_timestamp: Option<DateTime>,
    deletion_timestamp: Option<DateTime>,
    labels: Option<HashMap<String, String>>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PodStatus {
    phase: Option<String>,
    conditions: Option<Vec<PodCondition>>,
    init_container_statuses: Option<Vec<ContainerStatus>>,
    // absent for a newly created pending pod
    container_statuses: Option<Vec<ContainerStatus>>,
    start_time: Option<DateTime>,
    #[serde(rename = "hostIP")]
    host_ip: Option<String>,
    #[serde(rename = "podIP")]
    pod_ip: Option<String>,
    reason: Option<String>,
    message: Option<String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ContainerStatus {
    name: Option<String>,
    image: Option<String>,
    // whether the container passes its readiness probe
    ready: Option<bool>,
    restart_count: Option<u32>,
    state: Option<ContainerState>,
    last_state: Option<ContainerState>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct ContainerState {
    running: Option<ContainerStateRunning>,
    waiting: Option<ContainerStateWaiting>,
    terminated: Option<ContainerStateTerminated>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ContainerStateRunning {
    started_at: Option<DateTime>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct ContainerStateWaiting {
    reason: Option<String>,
    message: Option<String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ContainerStateTerminated {
    exit_code: i32,
    reason: Option<String>,
    message: Option<String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PodCondition {
    #[serde(rename = "type")]
    kind: String,
    status: String,
    last_transition_time: Option<DateTime>,
    reason: Option<String>,
    message: Option<String>,
}

#[cfg(test)]
mod tests {
    use framework::json::from_json;
    use framework::time::DateTime;
    use framework::time::SignedDuration;

    use super::ContainerState;
    use super::ContainerStateTerminated;
    use super::ContainerStateWaiting;
    use super::ContainerStatus;
    use super::Pod;
    use super::check;

    fn pod(phase: &str) -> Pod {
        let mut pod = Pod::default();
        pod.status.phase = Some(phase.to_owned());
        pod.status.container_statuses = Some(vec![ContainerStatus::default()]);
        pod
    }

    fn status(pod: &mut Pod) -> &mut ContainerStatus {
        pod.status.container_statuses.as_mut().unwrap().first_mut().unwrap()
    }

    fn after_mins(time: DateTime, mins: i64) -> DateTime {
        time.add_duration(SignedDuration::from_mins(mins)).unwrap()
    }

    fn waiting(reason: &str, message: &str) -> ContainerState {
        ContainerState {
            waiting: Some(ContainerStateWaiting { reason: Some(reason.to_owned()), message: Some(message.to_owned()) }),
            ..ContainerState::default()
        }
    }

    fn terminated(reason: &str, exit_code: i32) -> ContainerState {
        ContainerState {
            terminated: Some(ContainerStateTerminated { exit_code, reason: Some(reason.to_owned()), message: None }),
            ..ContainerState::default()
        }
    }

    #[test]
    fn check_with_termination() {
        let delete_time = DateTime::now();
        let mut pod = pod("Pending");
        pod.metadata.deletion_timestamp = Some(delete_time);

        assert_eq!(check(&pod, after_mins(delete_time, 1)), None);
        assert_eq!(check(&pod, after_mins(delete_time, 5)).as_deref(), Some("pod is still in deletion, elapsed=PT5M"));
    }

    #[test]
    fn check_with_phase() {
        assert_eq!(check(&pod("Succeeded"), DateTime::now()), None);
        assert_eq!(check(&pod("Failed"), DateTime::now()).as_deref(), Some("unexpected pod phase, phase=Failed"));
    }

    #[test]
    fn check_with_crash_loop_back_off() {
        let mut pod = pod("Running");
        status(&mut pod).state = Some(waiting("CrashLoopBackOff", "Back-off 5m0s restarting failed container"));

        assert_eq!(
            check(&pod, DateTime::now()).as_deref(),
            Some("CrashLoopBackOff: Back-off 5m0s restarting failed container")
        );
    }

    #[test]
    fn check_with_oom_kill() {
        let mut pod = pod("Running");
        status(&mut pod).last_state = Some(terminated("OOMKilled", 137));

        assert_eq!(
            check(&pod, DateTime::now()).as_deref(),
            Some("pod was terminated, reason=OOMKilled, exit_code=137")
        );
    }

    #[test]
    fn check_with_failed_to_start() {
        let mut pod = pod("Running");
        status(&mut pod).last_state = Some(terminated("Error", 1));

        assert_eq!(check(&pod, DateTime::now()).as_deref(), Some("pod was terminated, reason=Error, exit_code=1"));

        // restarted and ready again
        status(&mut pod).ready = Some(true);
        assert_eq!(check(&pod, DateTime::now()), None);
    }

    #[test]
    fn check_with_not_ready() {
        let start_time = DateTime::now();

        let mut pod = pod("Pending");
        pod.metadata.creation_timestamp = Some(start_time);

        assert_eq!(check(&pod, after_mins(start_time, 1)), None);
        assert_eq!(check(&pod, after_mins(start_time, 5)).as_deref(), Some("pod is not in ready state, uptime=PT5M"));

        let mut pod = self::pod("Running");
        status(&mut pod).ready = Some(false);
        pod.status.start_time = Some(start_time);

        assert_eq!(check(&pod, after_mins(start_time, 1)), None);
        assert_eq!(check(&pod, after_mins(start_time, 5)).as_deref(), Some("pod is not in ready state, uptime=PT5M"));
    }

    #[test]
    fn check_with_image_pull_back_off() {
        let mut pod = pod("Pending");
        status(&mut pod).state =
            Some(waiting("ImagePullBackOff", "Back-off pulling image \"gcr.io/project/ops/debug:latest\""));

        assert_eq!(
            check(&pod, DateTime::now()).as_deref(),
            Some("ImagePullBackOff: Back-off pulling image \"gcr.io/project/ops/debug:latest\"")
        );
    }

    #[test]
    fn check_with_unschedulable() {
        let pod: Pod = from_json(
            r#"{
                "metadata": {
                    "namespace": "platform",
                    "name": "backoffice-7b7655565f-9ptc7",
                    "creationTimestamp": "2021-11-23T14:47:34Z",
                    "deletionTimestamp": null,
                    "labels": {"app": "backoffice", "pod-template-hash": "7b7655565f"}
                },
                "status": {
                    "phase": "Pending",
                    "conditions": [
                        {
                            "type": "cloud.google.com/load-balancer-neg-ready",
                            "status": "True",
                            "lastProbeTime": null,
                            "lastTransitionTime": null,
                            "reason": "LoadBalancerNegTimeout"
                        },
                        {
                            "type": "PodScheduled",
                            "status": "False",
                            "lastTransitionTime": "2021-11-23T14:47:34Z",
                            "reason": "Unschedulable",
                            "message": "0/4 nodes are available: 1 Insufficient cpu."
                        }
                    ],
                    "containerStatuses": null,
                    "startTime": null,
                    "hostIP": null
                }
            }"#,
        )
        .unwrap();

        assert_eq!(check(&pod, DateTime::parse("2021-11-23T14:48:34Z").unwrap()), None);
        assert_eq!(
            check(&pod, DateTime::parse("2021-11-23T14:52:34Z").unwrap()).as_deref(),
            Some("Unschedulable: 0/4 nodes are available: 1 Insufficient cpu.")
        );
    }
}
