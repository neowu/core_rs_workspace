use std::sync::Arc;

use framework::exception::Exception;
use framework::system::CancellationToken;
use framework_kafka::Topic;
use framework_kafka::consumer::ConsumerConfig;
use framework_kafka::consumer::Message;
use framework_macro::ApiType;
use framework_macro::Validate;
use framework_macro::e2e_test;
use kafka_test::AppState;
use kafka_test::consumer_in_group;
use kafka_test::producer;
use kafka_test::topic;
use kafka_test::unique;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::Semaphore;

#[derive(Serialize, Deserialize, Debug, ApiType, Validate)]
struct TestMessage {
    value: i32,
}

#[e2e_test]
async fn commit() -> Result<(), Exception> {
    let topic_6 = topic::<TestMessage>("kafka_test_6");
    let group = unique(concat!(env!("CARGO_PKG_NAME"), "_commit"));
    let semaphore = Arc::new(Semaphore::new(0));

    let producer = producer();
    for i in 0..3 {
        producer.send(&topic_6, Some(i.to_string()), &TestMessage { value: i }).await.unwrap();
    }
    consume(group, &topic_6, &semaphore, 3).await?;

    // a restarted consumer of the group resumes after the committed messages, although it reads from earliest
    for i in 3..5 {
        producer.send(&topic_6, Some(i.to_string()), &TestMessage { value: i }).await.unwrap();
    }
    consume(group, &topic_6, &semaphore, 2).await?;
    assert_eq!(semaphore.available_permits(), 0);

    Ok(())
}

// runs a consumer until it handled the expected messages; shutdown handles and commits what it polled
async fn consume(
    group: &'static str,
    topic: &Topic<TestMessage>,
    semaphore: &Arc<Semaphore>,
    expected: u32,
) -> Result<(), Exception> {
    let shutdown_signal = CancellationToken::new();
    let mut consumer = consumer_in_group(group, &ConsumerConfig::default());
    consumer.add_handler(topic, test_message_handler);
    let consumer =
        tokio::spawn(consumer.start(Arc::new(AppState { semaphore: Arc::clone(semaphore) }), shutdown_signal.clone()));

    semaphore.acquire_many(expected).await?.forget();
    shutdown_signal.cancel();
    consumer.await?;
    Ok(())
}

async fn test_message_handler(state: &AppState, _message: Message<TestMessage>) -> Result<(), Exception> {
    state.semaphore.add_permits(1);
    Ok(())
}
