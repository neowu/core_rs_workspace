use framework::console;
use framework_macro::ApiType;
use framework_macro::Validate;
use framework_nats::Client;
use framework_nats::jetstream;
use framework_nats::jetstream::consumer::AckPolicy;
use framework_nats::jetstream::consumer::DeliverPolicy;
use framework_nats::jetstream::consumer::pull;
use framework_nats::jetstream::stream::Config;
use serde::Deserialize;
use serde::Serialize;

pub const STREAM: &str = "nats_test_stream";

#[derive(Serialize, Deserialize, Debug, ApiType, Validate)]
pub struct TestMessage {
    pub value: i32,
}

// the consumer is created before the test starts its own, to receive every new message, since
// deliver_policy = New, and recreated so a rerun does not inherit messages a previous run left unacked
pub async fn setup(durable: &str, ack_policy: AckPolicy) -> Client {
    let client = framework_nats::connect("nats.test:4222").await;
    let context = jetstream::new(client.clone());

    console!("create jetstream, name={STREAM}");
    context
        .create_or_update_stream(Config {
            name: STREAM.to_owned(),
            subjects: vec!["nats_test.>".to_owned()],
            ..Default::default()
        })
        .await
        .expect("create jetstream stream");

    let _deleted = context.delete_consumer_from_stream(durable, STREAM).await;
    context
        .create_consumer_on_stream(
            pull::Config {
                durable_name: Some(durable.to_owned()),
                deliver_policy: DeliverPolicy::New,
                ack_policy,
                ..Default::default()
            },
            STREAM,
        )
        .await
        .expect("create jetstream consumer");

    client
}
