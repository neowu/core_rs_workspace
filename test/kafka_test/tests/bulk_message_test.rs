use std::sync::Arc;

use framework::exception::Exception;
use framework::system::CancellationToken;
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
async fn bulk_message() -> Result<(), Exception> {
    let topic_3 = topic::<TestMessage>("kafka_test_3");

    // topics are auto created on first send, consumer reads them from earliest
    let producer = producer();
    for i in 0..10 {
        producer.send(&topic_3, Some(i.to_string()), &TestMessage { value: i }).await.unwrap();
    }

    let handled = Arc::new(Semaphore::new(0));

    // the test drives shutdown itself, System only cancels on a signal
    let shutdown_signal = CancellationToken::new();
    let mut consumer = consumer(unique(concat!(env!("CARGO_PKG_NAME"), "_bulk")), &config());
    consumer.add_bulk_handler(&topic_3, test_bulk_message_handler);
    let consumer = tokio::spawn(consumer.start(Arc::clone(&handled), shutdown_signal.clone()));

    let _permits = handled.acquire_many(10).await.unwrap();
    shutdown_signal.cancel();

    consumer.await.unwrap();

    Ok(())
}

async fn test_bulk_message_handler(handled: &Semaphore, messages: Vec<Message<TestMessage>>) -> Result<(), Exception> {
    for message in messages {
        assert_eq!(message.key, Some(message.payload.value.to_string()));
        handled.add_permits(1);
    }
    Ok(())
}
