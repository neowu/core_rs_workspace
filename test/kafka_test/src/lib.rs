use std::time::Duration;

use framework::time::DateTime;
use framework_kafka::Topic;
use framework_kafka::consumer::ConsumerConfig;
use framework_kafka::consumer::MessageConsumer;
use framework_kafka::producer::Producer;
use framework_macro::ApiType;
use framework_macro::Validate;
use serde::Deserialize;
use serde::Serialize;

const BROKER: &str = "kafka.test:9092";

#[derive(Serialize, Deserialize, Debug, ApiType, Validate)]
pub struct TestMessage {
    pub value: i32,
}

// topics and groups are unique per run and auto created, so each test starts clean without leftover messages
// or stale group members from previous runs
pub fn unique(name: &str) -> &'static str {
    format!("{name}_{}", DateTime::now().unix_timestamp_millis()).leak()
}

pub fn topic<T>(name: &str) -> Topic<T> {
    Topic::new(unique(name))
}

pub fn producer() -> Producer {
    Producer::new(BROKER.to_owned())
}

// earliest, messages are sent before the new group subscribes; a batch is handled once poll_max_wait_time
// has passed, a short one keeps the test short
pub fn config() -> ConsumerConfig {
    ConsumerConfig {
        auto_offset_reset: "earliest",
        poll_max_wait_time: Duration::from_millis(100),
        ..ConsumerConfig::default()
    }
}

pub fn consumer<S>(group_id: &'static str, config: &ConsumerConfig) -> MessageConsumer<S>
where
    S: Send + Sync + 'static,
{
    MessageConsumer::new(BROKER.to_owned(), group_id, config)
}
