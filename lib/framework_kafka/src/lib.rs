use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use framework::system::Running;
use framework::system::System;

use crate::consumer::MessageConsumer;

pub mod consumer;
pub mod producer;

mod error_code {
    use framework::exception::ErrorCode;

    pub(crate) const KAFKA_INVALID_MESSAGE: ErrorCode = ErrorCode::new("KAFKA_INVALID_MESSAGE");
    pub(crate) const KAFKA_LONG_CONSUMER_LAG: ErrorCode = ErrorCode::new("KAFKA_LONG_CONSUMER_LAG");
}

pub struct Topic<T> {
    // lint: expect(unused_pub) api for other workspaces
    pub name: &'static str,
    _marker: PhantomData<T>,
}

impl<T> Topic<T> {
    pub const fn new(name: &'static str) -> Topic<T> {
        Topic { name, _marker: PhantomData }
    }
}

type Header = &'static str;
const REF_ID: Header = "ref_id";
const CLIENT: Header = "client";

// a message older than this when its handler starts is a warning, the consumer is falling behind
const LONG_CONSUMER_LAG_THRESHOLD: Duration = Duration::from_secs(30);

/// Starts the consumer with its metrics and the topics of its handlers listed in `GET /_sys/api`.
pub trait SystemKafkaExt {
    fn start_kafka_consumer<S>(&mut self, consumer: MessageConsumer<S>, state: Arc<S>)
    where
        S: Send + Sync + 'static;
}

impl SystemKafkaExt for System<Running> {
    fn start_kafka_consumer<S>(&mut self, consumer: MessageConsumer<S>, state: Arc<S>)
    where
        S: Send + Sync + 'static,
    {
        self.add_metrics(consumer.metrics());
        self.add_api(consumer.api());
        self.start_service(|token| consumer.start(state, token));
    }
}
