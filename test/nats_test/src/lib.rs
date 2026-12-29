use framework::console;
use framework::system::CancellationToken;
use framework_macro::ApiType;
use framework_macro::Validate;
use framework_nats::Client;
use framework_nats::jetstream::StreamConfig;
use framework_nats::producer::Producer;
use serde::Deserialize;
use serde::Serialize;
use tokio::task::JoinHandle;

pub const SERVER: &str = "nats.test:4222";
pub const STREAM: &str = "nats_test_stream";

#[derive(Serialize, Deserialize, Debug, ApiType, Validate)]
pub struct TestMessage {
    pub value: i32,
}

// the consumer is created before the test starts its own, to receive every new message, since
// deliver_policy = New, and recreated so a rerun does not inherit messages a previous run left unacked
pub async fn setup(durable: &'static str) -> Client {
    let client = Client::new(SERVER);

    console!("create jetstream, name={STREAM}");
    client
        .create_or_update_stream(&StreamConfig { name: STREAM, subjects: vec!["nats_test.>"], ..Default::default() })
        .await
        .expect("create jetstream stream");

    client.delete_consumer(STREAM, durable).await.expect("delete jetstream consumer");
    client.create_or_update_consumer(STREAM, durable, &[], true).await.expect("create jetstream consumer");

    client
}

// as `start_nats_producer` does with `System`, the task ends once what is queued is sent after `stop`
pub fn start_producer(client: Client, stop: &CancellationToken) -> (Producer, JoinHandle<()>) {
    let (producer, delivery) = Producer::new(client);
    (producer, tokio::spawn(delivery.start(stop.clone())))
}
