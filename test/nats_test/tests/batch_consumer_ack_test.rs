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
use tokio::sync::Semaphore;
use tokio::time::timeout;

struct State {
    received: Semaphore,
    release: CancellationToken,
}

// a batch acks only its own messages: earlier ones that are delivered and not handled yet, here by another
// instance, stay pending; the same goes for what is on the way when a connection fails
#[e2e_test]
async fn batch_consumer_ack() -> Result<(), Exception> {
    let durable = concat!(env!("CARGO_PKG_NAME"), "_batch_ack");
    let client = setup(durable).await;

    let subject: Subject<TestMessage> = Subject::new("nats_test.batch_ack");
    let config = BatchConsumerConfig { batch_max_wait: Duration::from_millis(100), ..BatchConsumerConfig::default() };
    let start = |state: &Arc<State>, shutdown_signal: &CancellationToken| {
        let consumer = BatchConsumer::new(client.clone(), STREAM, durable, &subject, handler, config);
        tokio::spawn(consumer.start(Arc::clone(state), shutdown_signal.clone()))
    };

    // stored before the consumer pulls, so one batch takes them all
    let stop = CancellationToken::new();
    let (producer, delivery) = start_producer(client.clone(), &stop);
    for value in 0..5 {
        producer.send(&subject, &TestMessage { value })?;
    }
    stop.cancel();
    delivery.await.unwrap();
    let busy = Arc::new(State { received: Semaphore::new(0), release: CancellationToken::new() });
    let busy_shutdown_signal = CancellationToken::new();
    let busy_consumer = start(&busy, &busy_shutdown_signal);
    received(&busy, 5).await;

    let (producer, _delivery) = start_producer(client.clone(), &CancellationToken::new());
    for value in 5..10 {
        producer.send(&subject, &TestMessage { value })?;
    }
    let next = Arc::new(State { received: Semaphore::new(0), release: CancellationToken::new() });
    next.release.cancel();
    let next_shutdown_signal = CancellationToken::new();
    let next_consumer = start(&next, &next_shutdown_signal);
    received(&next, 5).await;
    next_shutdown_signal.cancel();
    next_consumer.await.unwrap();

    let info = client.consumer_info(STREAM, durable).await?;
    assert_eq!(info.num_ack_pending, 5, "the batch of the busy handler must stay pending");

    busy_shutdown_signal.cancel();
    busy.release.cancel();
    busy_consumer.await.unwrap();

    let info = client.consumer_info(STREAM, durable).await?;
    assert_eq!(info.num_ack_pending, 0, "every message must be acked");

    Ok(())
}

async fn handler(state: &State, messages: Vec<TestMessage>) -> Result<(), Exception> {
    state.received.add_permits(messages.len());
    state.release.cancelled().await;
    Ok(())
}

async fn received(state: &State, count: u32) {
    timeout(Duration::from_secs(5), state.received.acquire_many(count))
        .await
        .expect("handler must receive the messages")
        .expect("semaphore is open")
        .forget();
}
