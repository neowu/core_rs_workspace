use std::sync::Arc;
use std::time::Duration;

use framework::api::ApiDefinition;
use framework::exception::Exception;
use framework::json::to_json;
use framework::log;
use framework::system::CancellationToken;
use framework_macro::ApiType;
use framework_macro::Validate;
use framework_macro::e2e_test;
use framework_nats::Subject;
use framework_nats::consumer::Consumer;
use framework_nats::consumer::ConsumerConfig;
use framework_nats::consumer::Message;
use framework_nats::jetstream::consumer::AckPolicy;
use framework_nats::producer::Producer;
use nats_test::STREAM;
use nats_test::setup;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::Semaphore;

#[derive(Serialize, Deserialize, Debug, ApiType, Validate)]
struct TestMessage {
    #[not_blank]
    value: String,
}

#[derive(Serialize, Deserialize, Debug, ApiType, Validate)]
struct TestMessage2 {
    value: i32,
}

#[e2e_test]
async fn single_message() -> Result<(), Exception> {
    let durable = env!("CARGO_PKG_NAME");
    let client = setup(durable, AckPolicy::Explicit).await;

    let subject_1: Subject<TestMessage> = Subject::new("nats_test.1");
    let subject_2: Subject<TestMessage2> = Subject::new("nats_test.2");
    let handled = Arc::new(Semaphore::new(0));

    // the test drives shutdown itself, System only cancels on a signal
    let shutdown_signal = CancellationToken::new();
    // the consumer stops at the end of a pull, a short one keeps the shutdown short
    let config = ConsumerConfig { batch_max_wait: Duration::from_millis(100), ..ConsumerConfig::default() };
    let mut consumer = Consumer::new(client.clone(), STREAM, durable, config);
    consumer.add_handler(&subject_1, test_message_handler);
    consumer.add_handler(&subject_2, test_message_handler_2);

    // what `System::add_api` adds to `/_sys/api`
    let mut api = ApiDefinition::new(env!("CARGO_PKG_NAME"));
    consumer.api()(&mut api);
    let api = to_json(&api)?;
    assert!(api.contains(r#"{"topic":"nats_test.2","type":{"kind":"ref","name":"TestMessage2"}}"#), "api={api}");

    let consumer = tokio::spawn(consumer.start(Arc::clone(&handled), shutdown_signal.clone()));

    let producer = Producer::new(client);
    // the producer does not validate, the consumer skips it
    producer.send(&subject_1, &TestMessage { value: " ".to_owned() }).await.unwrap();
    producer.send(&subject_1, &TestMessage { value: "v1".to_owned() }).await.unwrap();
    producer.send(&subject_2, &TestMessage2 { value: 3 }).await.unwrap();

    let _permits = handled.acquire_many(2).await.unwrap();
    shutdown_signal.cancel();

    consumer.await.unwrap();
    assert_eq!(handled.available_permits(), 0, "invalid message must not reach the handler");

    Ok(())
}

async fn test_message_handler(handled: &Semaphore, message: Message<TestMessage>) -> Result<(), Exception> {
    log::trace();
    handled.add_permits(1);
    assert_eq!(message.subject, "nats_test.1");
    assert_eq!(message.payload.value, "v1");
    Ok(())
}

async fn test_message_handler_2(handled: &Semaphore, message: Message<TestMessage2>) -> Result<(), Exception> {
    log::trace();
    assert_eq!(message.subject, "nats_test.2");
    assert_eq!(message.payload.value, 3);
    handled.add_permits(1);
    Ok(())
}
