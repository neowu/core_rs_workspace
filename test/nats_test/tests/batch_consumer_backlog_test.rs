use std::sync::Arc;
use std::time::Duration;

use framework::exception::Exception;
use framework::system::CancellationToken;
use framework_macro::e2e_test;
use framework_nats::Subject;
use framework_nats::consumer::BatchConsumer;
use framework_nats::consumer::BatchConsumerConfig;
use nats_test::STREAM;
use nats_test::TestMessage;
use nats_test::setup;
use nats_test::start_producer;
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedSender;

// with a backlog, a batch fills up to batch_max_messages; the server default max_ack_pending (1000)
// would cut it at 1000 and leave it waiting for batch_max_wait
#[e2e_test]
async fn batch_consumer_backlog() -> Result<(), Exception> {
    let durable = concat!(env!("CARGO_PKG_NAME"), "_backlog");
    let client = setup(durable).await;

    // backlog stored before the consumer pulls
    let subject: Subject<TestMessage> = Subject::new("nats_test.backlog");
    let stop = CancellationToken::new();
    let (producer, delivery) = start_producer(client.clone(), &stop);
    for value in 0..2500 {
        producer.send(&subject, &TestMessage { value })?;
    }
    stop.cancel();
    delivery.await.unwrap();

    let (sender, mut batch_sizes) = mpsc::unbounded_channel();
    let shutdown_signal = CancellationToken::new();
    let config = BatchConsumerConfig {
        batch_max_messages: 2000,
        batch_max_wait: Duration::from_millis(300),
        ..BatchConsumerConfig::default()
    };
    let consumer = BatchConsumer::new(client, STREAM, durable, &subject, handler, config);
    let consumer = tokio::spawn(consumer.start(Arc::new(sender), shutdown_signal.clone()));

    assert_eq!(batch_sizes.recv().await, Some(2000));
    assert_eq!(batch_sizes.recv().await, Some(500));

    shutdown_signal.cancel();
    consumer.await.unwrap();

    Ok(())
}

async fn handler(sender: &UnboundedSender<usize>, messages: Vec<TestMessage>) -> Result<(), Exception> {
    sender.send(messages.len()).expect("receiver dropped");
    Ok(())
}
