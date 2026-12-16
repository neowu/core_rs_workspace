use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use framework::appender::ActionMessage;
use framework::appender::ContextValues;
use framework::appender::MetricsMessage;
use framework::config::EnvString;
use framework::exception::Severity;
use framework::spawn_action;
use framework::write_str;
use serde::Deserialize;

use crate::alert::slack::SlackClient;

mod slack;

// an ERROR needs immediate attention, a WARN is only worth a periodic reminder
const ERROR_INTERVAL: Duration = Duration::from_mins(5);
const WARN_INTERVAL: Duration = Duration::from_hours(4);

// bounds the state, an entry past its interval notifies on the next alert anyway, so dropping it only loses the count
const MAX_STATS: usize = 1_000;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AlertConfig {
    env: Option<String>,
    slack_token: EnvString,
    notifications: Vec<Notification>,
}

// routes an alert to a channel, an absent or empty condition matches everything
// unknown fields are denied, a mistyped condition would otherwise silently match everything
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Notification {
    channel: String,
    severity: Option<Severity>,
    #[serde(default)]
    sources: Vec<Source>,
    #[serde(default)]
    apps: Vec<String>,
    #[serde(default)]
    error_codes: Vec<String>,
}

// the log stream the alert comes from
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Source {
    Action,
    Metrics,
}

struct Alert<'a> {
    source: Source,
    id: &'a str,
    app: &'a str,
    severity: Severity,
    error_code: Option<&'a str>,
    error_message: Option<&'a str>,
}

struct AlertStat {
    last_sent: Instant,
    count_since_last_sent: u32,
}

/// Throttles alerts per app / severity / error_code and notifies the slack channels they are routed to.
/// The state is in memory only: one processor is assumed to consume the whole log stream.
pub(crate) struct AlertService {
    env: Option<String>,
    notifications: Vec<Notification>,
    stats: Mutex<HashMap<String, AlertStat>>,
    // shared with the spawned notification task, which outlives this call
    slack: Arc<SlackClient>,
}

impl AlertService {
    pub(crate) fn new(config: AlertConfig) -> AlertService {
        let token = String::from(config.slack_token);
        assert!(!token.is_empty(), "slack token must not be empty");
        assert!(!config.notifications.is_empty(), "alert notifications must not be empty");
        for notification in &config.notifications {
            assert!(!notification.channel.is_empty(), "alert notification channel must not be empty");
        }
        AlertService {
            env: config.env,
            notifications: config.notifications,
            stats: Mutex::new(HashMap::new()),
            slack: Arc::new(SlackClient::new(token)),
        }
    }

    pub(crate) fn process_action(&self, message: &ActionMessage) {
        // most actions are INFO, filter before touching the lock
        if message.severity == Severity::Info {
            return;
        }
        self.process(
            &Alert {
                source: Source::Action,
                id: &message.id,
                app: &message.app,
                severity: message.severity,
                error_code: message.error_code.as_deref(),
                error_message: message.error_message.as_deref(),
            },
            &action_info(&message.kind, &message.context),
        );
    }

    pub(crate) fn process_metrics(&self, message: &MetricsMessage) {
        if message.severity == Severity::Info {
            return;
        }
        self.process(
            &Alert {
                source: Source::Metrics,
                id: &message.id,
                app: &message.app,
                severity: message.severity,
                error_code: message.error_code.as_deref(),
                error_message: message.error_message.as_deref(),
            },
            &format!("host: {}", message.host),
        );
    }

    // info is the message specific line shown right under the id
    fn process(&self, alert: &Alert<'_>, info: &str) {
        // route before throttling, an alert no channel wants must not take a stats slot
        let channels = self.channels(alert);
        if channels.is_empty() {
            return;
        }
        let Some(count) = self.check(alert) else { return };

        let message: Arc<str> = message(self.env.as_deref(), alert, info, count).into();
        let severity = alert.severity;
        // notify out of band, slack must never slow down log ingestion nor fail the batch
        // one task per channel, a failed channel must not hold back the others
        for channel in channels {
            let channel = channel.to_owned();
            let message = Arc::clone(&message);
            let slack = Arc::clone(&self.slack);
            spawn_action!("notify_slack", async move { slack.send(&channel, severity, &message).await });
        }
    }

    // notifications may share a channel, which still gets the alert once
    fn channels(&self, alert: &Alert<'_>) -> Vec<&str> {
        let mut channels: Vec<&str> = Vec::new();
        for notification in &self.notifications {
            if notification.matches(alert) && !channels.contains(&notification.channel.as_str()) {
                channels.push(&notification.channel);
            }
        }
        channels
    }

    /// Returns how many alerts were suppressed since the last notification, or `None` to stay silent.
    fn check(&self, alert: &Alert<'_>) -> Option<u32> {
        let interval = if alert.severity == Severity::Error { ERROR_INTERVAL } else { WARN_INTERVAL };
        let key = alert_key(alert);
        let now = Instant::now();

        let mut stats = self.stats.lock().unwrap();

        if let Some(stat) = stats.get_mut(&key) {
            if now.saturating_duration_since(stat.last_sent) < interval {
                stat.count_since_last_sent += 1;
                return None;
            }
            let count = stat.count_since_last_sent;
            stat.last_sent = now;
            stat.count_since_last_sent = 0;
            return Some(count);
        }

        if stats.len() >= MAX_STATS {
            stats.retain(|_, stat| now.saturating_duration_since(stat.last_sent) < WARN_INTERVAL);
        }
        stats.insert(key, AlertStat { last_sent: now, count_since_last_sent: 0 });
        Some(0)
    }
}

impl Notification {
    fn matches(&self, alert: &Alert<'_>) -> bool {
        self.severity.is_none_or(|severity| severity == alert.severity)
            && (self.sources.is_empty() || self.sources.contains(&alert.source))
            && (self.apps.is_empty() || self.apps.iter().any(|app| app == alert.app))
            && (self.error_codes.is_empty() || self.error_codes.iter().any(|code| code == error_code(alert)))
    }
}

// WARN and ERROR may share an error code, so severity is part of the key
fn alert_key(alert: &Alert<'_>) -> String {
    let mut key = String::with_capacity(64);
    write_str!(key, "{}/{}/{}", alert.app, alert.severity, error_code(alert));
    key
}

fn error_code<'a>(alert: &Alert<'a>) -> &'a str {
    alert.error_code.unwrap_or("UNASSIGNED")
}

fn message(env: Option<&str>, alert: &Alert<'_>, info: &str, count: u32) -> String {
    let mut message = String::with_capacity(256);
    // the first notification of a key has nothing to count yet
    if count > 0 {
        write_str!(message, "[{count}] ");
    }
    write_str!(message, "{}: *", alert.severity);
    if let Some(env) = env {
        write_str!(message, "{env} / ");
    }
    write_str!(
        message,
        "{}*\nid: {}\n{}\nerror_code: *{}*\nmessage: {}\n",
        alert.app,
        alert.id,
        info,
        error_code(alert),
        alert.error_message.unwrap_or_default()
    );
    message
}

fn action_info(kind: &str, context: &[(Cow<'static, str>, ContextValues)]) -> String {
    let mut line = String::with_capacity(64);
    write_str!(line, "kind: {kind}");
    // the interesting field differs per kind, an action carries only the ones its own framework layer set
    match kind {
        "http" => {
            // an api request names the handler; a static resource or unmatched path only has the request line
            if let Some(name) = context_value(context, "fn") {
                write_str!(line, ", fn={name}");
            } else if let Some(url) = context_value(context, "uri") {
                write_str!(line, ", method={}, url={url}", context_value(context, "method").unwrap_or_default());
            }
        }
        "message" => {
            // kafka names the topic, nats the subject
            if let Some(topic) = context_value(context, "topic") {
                write_str!(line, ", topic={topic}");
            } else if let Some(subject) = context_value(context, "subject") {
                write_str!(line, ", subject={subject}");
            }
        }
        "task" => {
            if let Some(task) = context_value(context, "task") {
                write_str!(line, ", task={task}");
            }
        }
        "nats" => {
            if let Some(name) = context_value(context, "fn") {
                write_str!(line, ", fn={name}");
            }
        }
        _ => {}
    }
    line
}

fn context_value<'a>(context: &'a [(Cow<'static, str>, ContextValues)], key: &str) -> Option<&'a str> {
    context.iter().find(|(name, _)| name.as_ref() == key).and_then(|(_, values)| values.first()).map(String::as_str)
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::time::Duration;
    use std::time::Instant;

    use framework::appender::ContextValues;
    use framework::exception::Severity;
    use framework::json::from_json;

    use super::AlertService;
    use super::AlertStat;
    use super::ERROR_INTERVAL;
    use super::MAX_STATS;
    use super::WARN_INTERVAL;
    use super::alert_key;
    use super::message;
    use crate::alert::Alert;
    use crate::alert::AlertConfig;
    use crate::alert::Source;
    use crate::alert::action_info;

    fn service() -> AlertService {
        service_with(r#"[{"channel": "error", "severity": "ERROR"}, {"channel": "warn", "severity": "WARN"}]"#)
    }

    fn service_with(notifications: &str) -> AlertService {
        let config = format!(r#"{{"env": "env", "slack_token": "token", "notifications": {notifications}}}"#);
        AlertService::new(from_json::<AlertConfig>(&config).unwrap())
    }

    fn alert(severity: Severity) -> Alert<'static> {
        Alert {
            source: Source::Action,
            id: "id",
            app: "app",
            severity,
            error_code: Some("ERROR_CODE"),
            error_message: Some("error message"),
        }
    }

    fn context(entries: &[(&str, &str)]) -> Vec<(Cow<'static, str>, ContextValues)> {
        entries.iter().map(|(key, value)| ((*key).to_owned().into(), [(*value).to_owned()].into())).collect()
    }

    // moves the last sent time of every entry back, to simulate the interval passing
    fn rewind(service: &AlertService, duration: Duration) {
        let mut stats = service.stats.lock().unwrap();
        for stat in stats.values_mut() {
            stat.last_sent = stat.last_sent.checked_sub(duration).expect("instant must be in range");
        }
    }

    #[test]
    fn key_includes_severity() {
        assert_eq!(alert_key(&alert(Severity::Error)), "app/ERROR/ERROR_CODE");
        assert_eq!(alert_key(&alert(Severity::Warn)), "app/WARN/ERROR_CODE");
    }

    #[test]
    fn key_without_error_code() {
        let mut alert = alert(Severity::Error);
        alert.error_code = None;

        assert_eq!(alert_key(&alert), "app/ERROR/UNASSIGNED");
    }

    #[test]
    fn first_alert_notifies() {
        let service = service();

        assert_eq!(service.check(&alert(Severity::Error)), Some(0));
    }

    #[test]
    fn alert_within_interval_is_suppressed() {
        let service = service();
        let alert = alert(Severity::Error);

        assert_eq!(service.check(&alert), Some(0));
        assert_eq!(service.check(&alert), None);
        assert_eq!(service.check(&alert), None);
    }

    #[test]
    fn alert_after_interval_notifies_with_suppressed_count() {
        let service = service();
        let alert = alert(Severity::Error);

        service.check(&alert);
        service.check(&alert);
        service.check(&alert);
        rewind(&service, ERROR_INTERVAL);

        assert_eq!(service.check(&alert), Some(2));
        // the count restarts after each notification
        assert_eq!(service.check(&alert), None);
        rewind(&service, ERROR_INTERVAL);
        assert_eq!(service.check(&alert), Some(1));
    }

    #[test]
    fn warn_uses_longer_interval() {
        let service = service();
        let alert = alert(Severity::Warn);

        service.check(&alert);
        service.check(&alert);
        rewind(&service, ERROR_INTERVAL);

        assert_eq!(service.check(&alert), None);
        rewind(&service, WARN_INTERVAL);
        assert_eq!(service.check(&alert), Some(2));
    }

    #[test]
    fn severities_are_throttled_separately() {
        let service = service();

        assert_eq!(service.check(&alert(Severity::Error)), Some(0));
        assert_eq!(service.check(&alert(Severity::Warn)), Some(0));
    }

    #[test]
    fn expired_stats_are_evicted_when_full() {
        let service = service();
        {
            let mut stats = service.stats.lock().unwrap();
            for index in 0..MAX_STATS {
                let stat = AlertStat { last_sent: Instant::now(), count_since_last_sent: 0 };
                stats.insert(format!("app/ERROR/CODE_{index}"), stat);
            }
        }
        rewind(&service, WARN_INTERVAL);

        assert_eq!(service.check(&alert(Severity::Error)), Some(0));
        assert_eq!(service.stats.lock().unwrap().len(), 1);
    }

    #[test]
    fn channels_by_severity() {
        let service = service();

        assert_eq!(service.channels(&alert(Severity::Error)), ["error"]);
        assert_eq!(service.channels(&alert(Severity::Warn)), ["warn"]);
    }

    #[test]
    fn channels_by_source() {
        let service = service_with(
            r#"[{"channel": "action", "sources": ["action"]}, {"channel": "metrics", "sources": ["metrics"]}]"#,
        );
        let mut alert = alert(Severity::Error);

        assert_eq!(service.channels(&alert), ["action"]);
        alert.source = Source::Metrics;
        assert_eq!(service.channels(&alert), ["metrics"]);
    }

    #[test]
    fn channels_by_app_and_error_code() {
        let service = service_with(
            r#"[{"channel": "app", "apps": ["app", "website"], "error_codes": ["ERROR_CODE"]},
                {"channel": "other", "apps": ["other"]},
                {"channel": "unassigned", "error_codes": ["UNASSIGNED"]}]"#,
        );
        let mut alert = alert(Severity::Warn);

        assert_eq!(service.channels(&alert), ["app"]);
        alert.error_code = None;
        assert_eq!(service.channels(&alert), ["unassigned"]);
        alert.app = "other";
        assert_eq!(service.channels(&alert), ["other", "unassigned"]);
    }

    #[test]
    fn channel_matched_twice_is_notified_once() {
        let service = service_with(r#"[{"channel": "all"}, {"channel": "all", "severity": "ERROR"}]"#);

        assert_eq!(service.channels(&alert(Severity::Error)), ["all"]);
    }

    #[test]
    fn unmatched_alert_has_no_channel() {
        let service = service_with(r#"[{"channel": "error", "severity": "ERROR", "apps": ["other"]}]"#);

        assert!(service.channels(&alert(Severity::Error)).is_empty());
    }

    #[test]
    fn config_denies_unknown_condition() {
        let config = r#"{"slack_token": "token", "notifications": [{"channel": "error", "indices": ["trace"]}]}"#;

        from_json::<AlertConfig>(config).unwrap_err();
    }

    #[test]
    fn message_with_env() {
        assert_eq!(
            message(Some("env"), &alert(Severity::Error), "kind: task", 0),
            "ERROR: *env / app*\nid: id\nkind: task\nerror_code: *ERROR_CODE*\nmessage: error message\n"
        );
    }

    #[test]
    fn message_without_count() {
        assert_eq!(
            message(None, &alert(Severity::Error), "kind: task", 0),
            "ERROR: *app*\nid: id\nkind: task\nerror_code: *ERROR_CODE*\nmessage: error message\n"
        );
    }

    #[test]
    fn message_with_count() {
        assert_eq!(
            message(None, &alert(Severity::Warn), "kind: task", 3),
            "[3] WARN: *app*\nid: id\nkind: task\nerror_code: *ERROR_CODE*\nmessage: error message\n"
        );
    }

    #[test]
    fn message_without_error() {
        let mut alert = alert(Severity::Error);
        alert.error_code = None;
        alert.error_message = None;

        assert_eq!(
            message(None, &alert, "kind: task", 0),
            "ERROR: *app*\nid: id\nkind: task\nerror_code: *UNASSIGNED*\nmessage: \n"
        );
    }

    #[test]
    fn info_of_api_request() {
        let context = context(&[("method", "GET"), ("uri", "/user/1"), ("fn", "UserServiceImpl::get")]);

        assert_eq!(action_info("http", &context), "kind: http, fn=UserServiceImpl::get");
    }

    #[test]
    fn info_of_non_api_request() {
        let context = context(&[("method", "GET"), ("uri", "/static/main.css")]);

        assert_eq!(action_info("http", &context), "kind: http, method=GET, url=/static/main.css");
    }

    #[test]
    fn info_of_message() {
        assert_eq!(action_info("message", &context(&[("topic", "topic")])), "kind: message, topic=topic");
        assert_eq!(action_info("message", &context(&[("subject", "subject")])), "kind: message, subject=subject");
    }

    #[test]
    fn info_of_task() {
        let context = context(&[("task", "init_clickhouse")]);

        assert_eq!(action_info("task", &context), "kind: task, task=init_clickhouse");
    }

    #[test]
    fn info_of_nats() {
        let context = context(&[("subject", "subject"), ("fn", "UserServiceImpl::get")]);

        assert_eq!(action_info("nats", &context), "kind: nats, fn=UserServiceImpl::get");
    }

    #[test]
    fn info_without_context() {
        assert_eq!(action_info("http", &[]), "kind: http");
    }
}
