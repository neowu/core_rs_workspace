use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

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
pub(crate) enum Source {
    Action,
    Stat,
    Event,
}

pub(crate) struct Alert<'a> {
    pub(crate) source: Source,
    pub(crate) id: &'a str,
    pub(crate) app: &'a str,
    pub(crate) severity: Severity,
    pub(crate) error_code: &'a str,
    pub(crate) error_message: Option<&'a str>,
    pub(crate) action: Option<&'a str>,
    pub(crate) host: Option<&'a str>,
}

// java core-ng result is OK / WARN / ERROR, and only a failed message carries an error code
pub(crate) fn severity(result: &str) -> Severity {
    if result == "WARN" { Severity::Warn } else { Severity::Error }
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

    pub(crate) fn process(&self, alert: &Alert<'_>) {
        // route before throttling, an alert no channel wants must not take a stats slot
        let channels = self.channels(alert);
        if channels.is_empty() {
            return;
        }
        let Some(count) = self.check(alert) else { return };

        let message: Arc<str> = message(self.env.as_deref(), alert, count).into();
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
            && (self.error_codes.is_empty() || self.error_codes.iter().any(|code| code == alert.error_code))
    }
}

// WARN and ERROR may share an error code, so severity is part of the key
fn alert_key(alert: &Alert<'_>) -> String {
    let mut key = String::with_capacity(64);
    write_str!(key, "{}/{}/{}", alert.app, alert.severity, alert.error_code);
    key
}

fn message(env: Option<&str>, alert: &Alert<'_>, count: u32) -> String {
    let mut message = String::with_capacity(256);
    // the first notification of a key has nothing to count yet
    if count > 0 {
        write_str!(message, "[{count}] ");
    }
    write_str!(message, "{}: *", alert.severity);
    if let Some(env) = env {
        write_str!(message, "{env} / ");
    }
    write_str!(message, "{}*\nid: {}\n", alert.app, alert.id);
    if let Some(host) = alert.host {
        write_str!(message, "host: {host}\n");
    }
    if let Some(action) = alert.action {
        write_str!(message, "action: {action}\n");
    }
    write_str!(message, "error_code: *{}*\nmessage: {}\n", alert.error_code, alert.error_message.unwrap_or_default());
    message
}

#[cfg(test)]
mod tests {
    use std::time::Duration;
    use std::time::Instant;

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
    use crate::alert::severity;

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
            error_code: "ERROR_CODE",
            error_message: Some("error message"),
            action: Some("api:get:/user"),
            host: None,
        }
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
            r#"[{"channel": "action", "sources": ["action"]},
                {"channel": "stat", "sources": ["stat"]},
                {"channel": "event", "sources": ["event"]}]"#,
        );
        let mut alert = alert(Severity::Error);

        assert_eq!(service.channels(&alert), ["action"]);
        alert.source = Source::Stat;
        assert_eq!(service.channels(&alert), ["stat"]);
        alert.source = Source::Event;
        assert_eq!(service.channels(&alert), ["event"]);
    }

    #[test]
    fn channels_by_app_and_error_code() {
        let service = service_with(
            r#"[{"channel": "app", "apps": ["app", "website"], "error_codes": ["ERROR_CODE"]},
                {"channel": "other", "apps": ["other"]}]"#,
        );
        let mut alert = alert(Severity::Warn);

        assert_eq!(service.channels(&alert), ["app"]);
        alert.error_code = "OTHER_ERROR_CODE";
        assert!(service.channels(&alert).is_empty());
        alert.app = "other";
        assert_eq!(service.channels(&alert), ["other"]);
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
    fn severity_from_result() {
        assert_eq!(severity("WARN"), Severity::Warn);
        assert_eq!(severity("ERROR"), Severity::Error);
    }

    #[test]
    fn message_with_env() {
        assert_eq!(
            message(Some("env"), &alert(Severity::Error), 0),
            "ERROR: *env / app*\nid: id\naction: api:get:/user\nerror_code: *ERROR_CODE*\nmessage: error message\n"
        );
    }

    #[test]
    fn message_with_count() {
        assert_eq!(
            message(None, &alert(Severity::Warn), 3),
            "[3] WARN: *app*\nid: id\naction: api:get:/user\nerror_code: *ERROR_CODE*\nmessage: error message\n"
        );
    }

    #[test]
    fn message_with_host() {
        let mut alert = alert(Severity::Error);
        alert.action = None;
        alert.host = Some("host");
        alert.error_message = None;

        assert_eq!(message(None, &alert, 0), "ERROR: *app*\nid: id\nhost: host\nerror_code: *ERROR_CODE*\nmessage: \n");
    }
}
