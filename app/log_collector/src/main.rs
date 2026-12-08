use std::sync::Arc;

use framework::load_config;
use framework::system::DefaultEnv;
use framework::system::System;
use framework::web::diagnostic;
use framework::web::server::HttpServer;
use framework::web::server::HttpServerConfig;
use framework_kafka::Topic;
use framework_kafka::producer::Producer;
use framework_nats::appender::NatsAppender;
use kafka::EventMessage;
use serde::Deserialize;

mod kafka;
mod web;

mod error_code {
    use framework::exception::ErrorCode;

    pub(crate) const INVALID_EVENT: ErrorCode = ErrorCode::new("INVALID_EVENT");
}

#[derive(Debug, Deserialize)]
struct AppConfig {
    nats_appender_url: String,
    kafka_uri: String,
}

pub(crate) struct AppState {
    topics: Topics,
    producer: Producer,
}

struct Topics {
    event: Topic<EventMessage>,
}

#[tokio::main]
async fn main() {
    let config: AppConfig = load_config!("assets/conf.json");

    let mut system = System::init(env!("CARGO_PKG_NAME"), DefaultEnv).await;
    let state = Arc::new(AppState {
        topics: Topics { event: Topic::new("event-v2") },
        producer: Producer::new(config.kafka_uri),
    });

    let app = web::routes(state);
    let http_server = HttpServer::new(HttpServerConfig::default());
    system.add_metrics(http_server.metrics());

    let system = system.start_logger(NatsAppender::new(&config.nats_appender_url).await);

    system.start_service(|token| http_server.start(app, token));

    system.start_service(|token| {
        HttpServer::new(HttpServerConfig { bind_address: "127.0.0.1:8081".to_owned(), ..Default::default() })
            .start(diagnostic::routes(), token)
    });

    system.wait().await;
    system.shutdown_logger().await;
}
