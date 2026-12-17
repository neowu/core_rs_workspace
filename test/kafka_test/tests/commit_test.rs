use std::sync::Arc;
use std::time::Duration;

use framework::exception::Exception;
use framework::system::CancellationToken;
use framework_kafka::Topic;
use framework_kafka::consumer::ConsumerConfig;
use framework_kafka::consumer::Message;
use framework_macro::e2e_test;
use kafka_test::TestMessage;
use kafka_test::config;
use kafka_test::consumer;
use kafka_test::producer;
use kafka_test::topic;
use kafka_test::unique;
use tokio::sync::Semaphore;

#[e2e_test]
async fn commit() -> Result<(), Exception> {
    let topic_6 = topic::<TestMessage>("kafka_test_6");
    let group = unique(concat!(env!("CARGO_PKG_NAME"), "_commit"));
    let handled = Arc::new(Semaphore::new(0));

    let producer = producer();
    for i in 0..3 {
        producer.send(&topic_6, Some(i.to_string()), &TestMessage { value: i }).await.unwrap();
    }
    consume(group, &topic_6, &handled, 3).await?;

    // a restarted consumer of the group resumes after the committed messages, although it reads from earliest
    for i in 3..5 {
        producer.send(&topic_6, Some(i.to_string()), &TestMessage { value: i }).await.unwrap();
    }
    consume(group, &topic_6, &handled, 2).await?;
    assert_eq!(handled.available_permits(), 0);

    Ok(())
}

// runs a consumer until it handled the expected messages; shutdown handles and commits what it polled
async fn consume(
    group: &'static str,
    topic: &Topic<TestMessage>,
    handled: &Arc<Semaphore>,
    expected: u32,
) -> Result<(), Exception> {
    let shutdown_signal = CancellationToken::new();
    // not the short wait of the other tests: after a member that left within a second of joining, the next
    // member of the group waits a heartbeat interval (5s) for its partitions
    let config = ConsumerConfig { poll_max_wait_time: Duration::from_secs(1), ..config() };
    let mut consumer = consumer(group, &config);
    consumer.add_handler(topic, test_message_handler);
    let consumer = tokio::spawn(consumer.start(Arc::clone(handled), shutdown_signal.clone()));

    handled.acquire_many(expected).await?.forget();
    shutdown_signal.cancel();
    consumer.await?;
    Ok(())
}

async fn test_message_handler(handled: &Semaphore, _message: Message<TestMessage>) -> Result<(), Exception> {
    handled.add_permits(1);
    Ok(())
}
