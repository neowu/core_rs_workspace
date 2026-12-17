use std::sync::Arc;
use std::time::Duration;

use framework::exception::Exception;
use framework::log;
use framework::system::CancellationToken;
use framework_macro::e2e_test;
use framework_nats::Subject;
use framework_nats::consumer::BatchConsumer;
use framework_nats::consumer::BatchConsumerConfig;
use framework_nats::consumer::Message;
use framework_nats::jetstream::consumer::AckPolicy;
use framework_nats::producer::Producer;
use nats_test::STREAM;
use nats_test::TestMessage;
use nats_test::setup;
use tokio::sync::Semaphore;

#[e2e_test]
async fn batch_message() -> Result<(), Exception> {
    let durable = concat!(env!("CARGO_PKG_NAME"), "_batch");
    let client = setup(durable, AckPolicy::All).await;

    let subject_3: Subject<TestMessage> = Subject::new("nats_test.3");
    let handled = Arc::new(Semaphore::new(0));

    // the test drives shutdown itself, System only cancels on a signal
    let shutdown_signal = CancellationToken::new();
    let batch_consumer = BatchConsumer::new(
        client.clone(),
        STREAM,
        durable,
        &subject_3,
        test_batch_message_handler,
        // the consumer stops at the end of a pull, a short one keeps the shutdown short
        BatchConsumerConfig { batch_max_wait: Duration::from_millis(100), ..BatchConsumerConfig::default() },
    );
    let batch_consumer = tokio::spawn(batch_consumer.start(Arc::clone(&handled), shutdown_signal.clone()));

    let producer = Producer::new(client);
    for i in 0..10 {
        producer.send(&subject_3, &TestMessage { value: i }).await.unwrap();
    }

    let _permits = handled.acquire_many(10).await.unwrap();
    shutdown_signal.cancel();

    batch_consumer.await.unwrap();

    Ok(())
}

async fn test_batch_message_handler(handled: &Semaphore, messages: Vec<Message<TestMessage>>) -> Result<(), Exception> {
    log::trace();
    for message in messages {
        assert_eq!(message.subject, "nats_test.3");
        handled.add_permits(1);
    }
    Ok(())
}
