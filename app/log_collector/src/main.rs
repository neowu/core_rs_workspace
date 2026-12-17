use std::sync::Arc;
use std::time::Duration;

use framework::load_config;
use framework::system::DefaultEnv;
use framework::system::System;
use framework::web::server::HttpServer;
use framework::web::server::HttpServerConfig;
use framework_kafka::Topic;
use framework_kafka::producer::Producer;
use framework_nats::appender::NatsAppender;
use log_interface::EVENT_TOPIC;
use log_interface::EventMessage;
use serde::Deserialize;

mod web;

mod error_code {
    use framework::exception::ErrorCode;

    pub(crate) const INVALID_EVENT: ErrorCode = ErrorCode::new("INVALID_EVENT");
}

#[derive(Debug, Deserialize)]
struct AppConfig {
    nats_appender_url: String,
    kafka_servers: String,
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

    let system = System::init(env!("CARGO_PKG_NAME"), DefaultEnv).await;
    let mut system = system.start_logger(NatsAppender::new(&config.nats_appender_url).await);

    let state =
        Arc::new(AppState { topics: Topics { event: EVENT_TOPIC }, producer: Producer::new(config.kafka_servers) });

    let app = web::routes(state);
    let http_server =
        HttpServer::new(HttpServerConfig { shutdown_delay: Duration::from_secs(10), ..Default::default() });
    system.start_http_server(http_server, app);

    system.run().await;
}
