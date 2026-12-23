use std::collections::HashMap;
use std::fmt::Debug;

use confluent_kafka::common::header::Headers as _;
use confluent_kafka::common::header::RecordHeaders;
use confluent_kafka::common::serialization::ByteArraySerializer;
use confluent_kafka::producer::KafkaProducer;
use confluent_kafka::producer::ProducerConfig;
use confluent_kafka::producer::ProducerRecord;
use framework::console;
use framework::exception::Exception;
use framework::json::to_json;
use framework::log;
use framework::span;
use framework::stats;
use framework::system;
use serde::Serialize;

use crate::header::CLIENT;
use crate::header::REF_ID;
use crate::topic::Topic;

pub struct Producer {
    producer: KafkaProducer<Vec<u8>, Vec<u8>>,
}

impl Producer {
    pub fn new(bootstrap_servers: String) -> Producer {
        console!("create kafka producer, broker={bootstrap_servers}");
        // two separate budgets, a send can take up to 10s to fail: max.block.ms bounds the metadata wait, then
        // delivery.timeout.ms the delivery, which must cover linger.ms + request.timeout.ms
        let props = HashMap::from([
            ("bootstrap.servers".to_owned(), bootstrap_servers),
            ("max.block.ms".to_owned(), "5000".to_owned()),
            ("delivery.timeout.ms".to_owned(), "5000".to_owned()),
            ("request.timeout.ms".to_owned(), "4000".to_owned()),
            ("compression.type".to_owned(), "zstd".to_owned()),
        ]);
        let config = ProducerConfig::new(&props).expect("failed to create producer config");
        let producer = KafkaProducer::new(config, ByteArraySerializer::new(), ByteArraySerializer::new())
            .expect("failed to create producer");
        Producer { producer }
    }

    pub async fn send<T>(&self, topic: &Topic<T>, key: Option<String>, message: &T) -> Result<(), Exception>
    where
        T: Serialize + Debug,
    {
        let _span = span!("kafka");
        let payload = to_json(message)?;

        let mut headers = RecordHeaders::new();
        if let Some(app) = system::app() {
            headers.add_with_key_value(CLIENT, Some(app.as_bytes()))?;
        }
        if let Some(ref_id) = log::current_action_id() {
            headers.add_with_key_value(REF_ID, Some(ref_id.as_str().as_bytes()))?;
        }
        // the producer stamps the record with the current time
        let record = ProducerRecord::with_partition_key_headers(
            topic.name.to_owned(),
            None,
            key.as_deref().map(str::as_bytes),
            Some(payload.as_bytes()),
            headers,
        )?;

        log!("send, topic={}, key={key:?}, payload={payload}", topic.name);
        stats!(kafka_write_messages = 1, kafka_write_bytes = payload.len());

        // the byte slice send writes key and payload straight into the batch; wait for the broker ack
        self.producer.send(record, None).await?.get().await?;
        Ok(())
    }
}
