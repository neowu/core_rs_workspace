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

// a message is done once it is delivered, so nothing is pending while the handler still runs
#[e2e_test]
async fn batch_consumer_no_ack() -> Result<(), Exception> {
    let durable = concat!(env!("CARGO_PKG_NAME"), "_batch_no_ack");
    let subject: Subject<TestMessage> = Subject::new("nats_test.batch_no_ack");
    let client = setup(durable).await;
    // an ack policy can't be updated
    client.delete_consumer(STREAM, durable).await?;
    client.create_or_update_consumer(STREAM, durable, &[subject.name], false).await?;

    // stored before the consumer pulls, so one batch takes them all
    let stop = CancellationToken::new();
    let (producer, delivery) = start_producer(client.clone(), &stop);
    for value in 0..5 {
        producer.send(&subject, &TestMessage { value })?;
    }
    stop.cancel();
    delivery.await.unwrap();

    let state = Arc::new(State { received: Semaphore::new(0), release: CancellationToken::new() });
    let shutdown_signal = CancellationToken::new();
    let config = BatchConsumerConfig { batch_max_wait: Duration::from_millis(100), ack: false, ..Default::default() };
    let consumer = BatchConsumer::new(client.clone(), STREAM, durable, &subject, handler, config);
    let consumer = tokio::spawn(consumer.start(Arc::clone(&state), shutdown_signal.clone()));
    received(&state, 5).await;

    let info = client.consumer_info(STREAM, durable).await?;
    assert_eq!(info.num_ack_pending, 0, "a delivered message must not wait for an ack");
    assert_eq!(info.num_pending, 0, "every message must be delivered");

    state.release.cancel();
    let (producer, _delivery) = start_producer(client.clone(), &CancellationToken::new());
    producer.send(&subject, &TestMessage { value: 5 })?;
    received(&state, 1).await;

    shutdown_signal.cancel();
    consumer.await.unwrap();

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
