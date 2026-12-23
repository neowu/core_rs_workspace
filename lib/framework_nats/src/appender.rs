use std::fmt::Debug;

use async_nats::Client;
use async_nats::ConnectOptions;
use framework::appender::ActionMessage;
use framework::appender::Appender;
use framework::appender::ConsoleAppender;
use framework::appender::MetricsMessage;
use framework::console;
use framework::exception::Severity;
use framework::json::to_json;
use framework::system;
use serde::Serialize;

use crate::subject::Subject;

pub const ACTION_SUBJECT: Subject<ActionMessage> = Subject::new("log.action");
pub const METRICS_SUBJECT: Subject<MetricsMessage> = Subject::new("log.metrics");

pub struct NatsAppender {
    client: Client,
}

impl NatsAppender {
    pub async fn new(url: &str) -> NatsAppender {
        console!("start nats log appender, url={url}");

        let app = system::app().expect("system must be created before the appender");
        let options = ConnectOptions::new().name(format!("{app}_log_appender"));

        let client = async_nats::connect_with_options(url, options)
            .await
            .unwrap_or_else(|e| panic!("failed to connect to log nats server, error={e}"));

        NatsAppender { client }
    }

    // a core publish still lands in the log stream, which captures log.>, without the jetstream reply inbox,
    // whose ack the appender would never await and the no_ack stream never sends
    async fn publish<T: Serialize + Debug>(&self, subject: &Subject<T>, message: &T) {
        let payload = to_json(message).expect("log message must be serializable");
        if let Err(e) = self.client.publish(subject.name, payload.into()).await {
            console!("ERROR failed to publish log message, subject={}, error={e}", subject.name);
        }
    }
}

impl Appender for NatsAppender {
    async fn append_action(&self, action: ActionMessage) {
        self.publish(&ACTION_SUBJECT, &action).await;

        if action.severity == Severity::Error {
            ConsoleAppender.append_action(action).await;
        }
    }

    async fn append_metrics(&self, metrics: MetricsMessage) {
        self.publish(&METRICS_SUBJECT, &metrics).await;

        if metrics.severity == Severity::Error {
            ConsoleAppender.append_metrics(metrics).await;
        }
    }

    // publish only queues the message on the client channel, the connection task owns the socket,
    // so without this the buffered messages die with the runtime
    async fn flush(&self) {
        if let Err(e) = self.client.flush().await {
            console!("ERROR failed to flush log messages, error={e}");
        }
    }
}
