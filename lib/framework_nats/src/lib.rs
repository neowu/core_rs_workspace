use std::sync::Arc;

use async_nats::ConnectOptions;
use framework::api::ApiType;
use framework::console;
use framework::handler::Handler;
use framework::system;
use framework::system::Running;
use framework::system::System;
use framework::validate::Validator;
use serde::de::DeserializeOwned;

use crate::consumer::BatchConsumer;
use crate::consumer::Consumer;
use crate::consumer::Message;

pub mod appender;
pub mod consumer;
mod header;
pub mod producer;
mod subject;

// callers use these through framework_nats, without depending on async-nats directly
pub use async_nats::Client;
pub use async_nats::jetstream;
pub use subject::Subject;

mod error_code {
    use framework::exception::ErrorCode;

    pub(crate) const NATS_INVALID_MESSAGE: ErrorCode = ErrorCode::new("NATS_INVALID_MESSAGE");
    pub(crate) const NATS_ACK_FAILED: ErrorCode = ErrorCode::new("NATS_ACK_FAILED");
    pub(crate) const NATS_LONG_CONSUMER_LAG: ErrorCode = ErrorCode::new("NATS_LONG_CONSUMER_LAG");
}

// one connection can be shared by consumers and producers within a process
pub async fn connect(url: &str) -> Client {
    console!("connect to nats, url={url}");
    let mut options = ConnectOptions::new();
    if let Some(app) = system::app() {
        options = options.name(app);
    }
    async_nats::connect_with_options(url, options).await.expect("failed to connect nats") // fail fast on startup
}

/// Starts the consumer with its metrics and the subjects of its handlers listed in `GET /_sys/api`.
pub trait SystemNatsExt {
    // lint: expect(unused_pub) api for apps outside the workspace, the apps here only use batch consumers
    fn start_nats_consumer<S>(&mut self, consumer: Consumer<S>, state: Arc<S>)
    where
        S: Send + Sync + 'static;

    fn start_nats_batch_consumer<S, M, H>(&mut self, consumer: BatchConsumer<S, M, H>, state: Arc<S>)
    where
        S: Send + Sync + 'static,
        M: ApiType + DeserializeOwned + Validator + Send + 'static,
        H: for<'a> Handler<'a, S, Vec<Message<M>>>;
}

impl SystemNatsExt for System<Running> {
    fn start_nats_consumer<S>(&mut self, consumer: Consumer<S>, state: Arc<S>)
    where
        S: Send + Sync + 'static,
    {
        self.add_metrics(consumer.metrics());
        self.add_api(consumer.api());
        self.start_service(|token| consumer.start(state, token));
    }

    fn start_nats_batch_consumer<S, M, H>(&mut self, consumer: BatchConsumer<S, M, H>, state: Arc<S>)
    where
        S: Send + Sync + 'static,
        M: ApiType + DeserializeOwned + Validator + Send + 'static,
        H: for<'a> Handler<'a, S, Vec<Message<M>>>,
    {
        self.add_metrics(consumer.metrics());
        self.add_api(consumer.api());
        self.start_service(|token| consumer.start(state, token));
    }
}
