use std::sync::Arc;

use framework::api::ApiType;
use framework::handler::Handler;
use framework::system::Running;
use framework::system::System;
use framework::validate::Validator;
use serde::de::DeserializeOwned;

use crate::consumer::BatchConsumer;
use crate::consumer::Consumer;
use crate::producer::Producer;

pub mod appender;
mod client;
mod connection;
pub mod consumer;
mod header;
pub mod jetstream;
mod link;
pub mod producer;
mod protocol;
mod subject;

pub use client::Client;
pub use subject::Subject;

mod error_code {
    use framework::exception::ErrorCode;

    pub(crate) const NATS_ERROR: ErrorCode = ErrorCode::new("NATS_ERROR");
    pub(crate) const NATS_MESSAGE_TOO_LARGE: ErrorCode = ErrorCode::new("NATS_MESSAGE_TOO_LARGE");
    pub(crate) const NATS_INVALID_MESSAGE: ErrorCode = ErrorCode::new("NATS_INVALID_MESSAGE");
    pub(crate) const NATS_QUEUE_FULL: ErrorCode = ErrorCode::new("NATS_QUEUE_FULL");
    pub(crate) const NATS_ACK_FAILED: ErrorCode = ErrorCode::new("NATS_ACK_FAILED");
    pub(crate) const NATS_LONG_CONSUMER_LAG: ErrorCode = ErrorCode::new("NATS_LONG_CONSUMER_LAG");
}

/// Starts what an app uses of nats with `System`.
pub trait SystemNatsExt {
    /// Starts a producer, what it has queued is sent at shutdown, after the services and tasks that use it.
    fn start_nats_producer(&self, client: Client) -> Producer;

    /// Starts the consumer with its metrics and the subjects of its handlers listed in `GET /_sys/api`.
    // lint: expect(unused_pub) api for apps outside the workspace, the apps here only use batch consumers
    fn start_nats_consumer<S>(&mut self, consumer: Consumer<S>, state: Arc<S>)
    where
        S: Send + Sync + 'static;

    fn start_nats_batch_consumer<S, M, H>(&mut self, consumer: BatchConsumer<S, M, H>, state: Arc<S>)
    where
        S: Send + Sync + 'static,
        M: ApiType + DeserializeOwned + Validator + Send + 'static,
        H: for<'a> Handler<'a, S, Vec<M>>;
}

impl SystemNatsExt for System<Running> {
    fn start_nats_producer(&self, client: Client) -> Producer {
        let (producer, delivery) = Producer::new(client);
        self.start_daemon(|token| delivery.start(token));
        producer
    }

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
        H: for<'a> Handler<'a, S, Vec<M>>,
    {
        self.add_metrics(consumer.metrics());
        self.add_api(consumer.api());
        self.start_service(|token| consumer.start(state, token));
    }
}
