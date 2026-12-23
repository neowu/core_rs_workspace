use std::sync::Arc;

use framework::system::Running;
use framework::system::System;

use crate::consumer::MessageConsumer;

pub mod consumer;
mod header;
pub mod producer;
mod topic;

pub use topic::Topic;

mod error_code {
    use framework::exception::ErrorCode;

    pub(crate) const KAFKA_INVALID_MESSAGE: ErrorCode = ErrorCode::new("KAFKA_INVALID_MESSAGE");
    pub(crate) const KAFKA_LONG_CONSUMER_LAG: ErrorCode = ErrorCode::new("KAFKA_LONG_CONSUMER_LAG");
}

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
