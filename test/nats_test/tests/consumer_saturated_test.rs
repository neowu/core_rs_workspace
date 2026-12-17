use std::sync::Arc;
use std::time::Duration;

use framework::exception::Exception;
use framework::system::CancellationToken;
use framework_macro::e2e_test;
use framework_nats::Subject;
use framework_nats::consumer::Consumer;
use framework_nats::consumer::ConsumerConfig;
use framework_nats::consumer::Message;
use framework_nats::jetstream::consumer::AckPolicy;
use framework_nats::producer::Producer;
use nats_test::STREAM;
use nats_test::TestMessage;
use nats_test::setup;
use tokio::sync::Semaphore;
use tokio::time::sleep;
use tokio::time::timeout;

struct State {
    release: CancellationToken,
    handled: Semaphore,
}

// handlers hold every permit past the end of the batch: what was pulled without a permit is queued and
// handled once they free up. Not held past expires + 5s, where async-nats drops what a blocked reader left
#[e2e_test]
async fn consumer_saturated() -> Result<(), Exception> {
    let durable = concat!(env!("CARGO_PKG_NAME"), "_saturated");
    let client = setup(durable, AckPolicy::Explicit).await;

    let subject: Subject<TestMessage> = Subject::new("nats_test.saturated");
    let state = Arc::new(State { release: CancellationToken::new(), handled: Semaphore::new(0) });

    let shutdown_signal = CancellationToken::new();
    let config =
        ConsumerConfig { max_concurrency: 2, batch_max_messages: 1000, batch_max_wait: Duration::from_millis(100) };
    let mut consumer = Consumer::new(client.clone(), STREAM, durable, config);
    consumer.add_handler(&subject, handler);
    let consumer = tokio::spawn(consumer.start(Arc::clone(&state), shutdown_signal.clone()));

    let producer = Producer::new(client);
    for i in 0..10 {
        producer.send(&subject, &TestMessage { value: i }).await?;
    }

    sleep(Duration::from_millis(300)).await;
    state.release.cancel();
    let handled = timeout(Duration::from_secs(5), state.handled.acquire_many(10)).await;
    assert!(handled.is_ok(), "every message must be handled once handlers free up");

    shutdown_signal.cancel();
    consumer.await.unwrap();

    Ok(())
}

async fn handler(state: &State, _message: Message<TestMessage>) -> Result<(), Exception> {
    state.release.cancelled().await;
    state.handled.add_permits(1);
    Ok(())
}
