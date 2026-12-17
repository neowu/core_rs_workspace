use std::sync::Arc;
use std::time::Duration;

use framework::exception::Exception;
use framework::system::CancellationToken;
use framework_macro::e2e_test;
use framework_nats::Subject;
use framework_nats::consumer::Consumer;
use framework_nats::consumer::ConsumerConfig;
use framework_nats::consumer::Message;
use framework_nats::jetstream;
use framework_nats::jetstream::consumer::AckPolicy;
use framework_nats::jetstream::consumer::Info;
use framework_nats::jetstream::consumer::PullConsumer;
use framework_nats::producer::Producer;
use nats_test::STREAM;
use nats_test::TestMessage;
use nats_test::setup;
use tokio::sync::Semaphore;
use tokio::time::sleep;
use tokio::time::timeout;

struct State {
    started: Semaphore,
    release: CancellationToken,
    handled: Semaphore,
}

// shutdown with messages pulled and queued behind a busy handler: the queued ones are nak'd and another
// instance handles them right away, the in-flight one finishes, none left for redelivery after ack_wait
#[e2e_test]
async fn consumer_drain() -> Result<(), Exception> {
    let durable = concat!(env!("CARGO_PKG_NAME"), "_drain");
    let client = setup(durable, AckPolicy::Explicit).await;

    let subject: Subject<TestMessage> = Subject::new("nats_test.drain");
    let state =
        Arc::new(State { started: Semaphore::new(0), release: CancellationToken::new(), handled: Semaphore::new(0) });
    let config =
        ConsumerConfig { max_concurrency: 1, batch_max_wait: Duration::from_millis(100), ..ConsumerConfig::default() };
    let start = |shutdown_signal: CancellationToken| {
        let mut consumer = Consumer::new(client.clone(), STREAM, durable, config);
        consumer.add_handler(&subject, handler);
        tokio::spawn(consumer.start(Arc::clone(&state), shutdown_signal))
    };
    let mut info: PullConsumer =
        jetstream::new(client.clone()).get_stream(STREAM).await.unwrap().get_consumer(durable).await.unwrap();

    // stored before the consumer pulls, so one pull takes them all: one to the handler, the rest queued behind it
    let producer = Producer::new(client.clone());
    for i in 0..10 {
        producer.send(&subject, &TestMessage { value: i }).await?;
    }
    wait_info(&mut info, |info| info.num_pending == 10).await;
    let shutdown_signal = CancellationToken::new();
    let consumer = start(shutdown_signal.clone());
    wait_info(&mut info, |info| info.num_ack_pending == 10).await;
    started(&state).await;

    // the handler is still busy: a second instance can only start one of the queued messages if it was nak'd
    shutdown_signal.cancel();
    let next_shutdown_signal = CancellationToken::new();
    let next_consumer = start(next_shutdown_signal.clone());
    started(&state).await;

    state.release.cancel();
    timeout(Duration::from_secs(5), consumer).await.expect("consumer must stop once drained").unwrap();
    let handled = timeout(Duration::from_secs(5), state.handled.acquire_many(10)).await;
    next_shutdown_signal.cancel();
    next_consumer.await.unwrap();
    assert!(handled.is_ok(), "every message must be handled");

    client.flush().await.unwrap();
    assert_eq!(info.info().await.unwrap().num_ack_pending, 0, "no message may be left unacked");

    Ok(())
}

async fn handler(state: &State, _message: Message<TestMessage>) -> Result<(), Exception> {
    state.started.add_permits(1);
    state.release.cancelled().await;
    state.handled.add_permits(1);
    Ok(())
}

async fn started(state: &State) {
    timeout(Duration::from_secs(5), state.started.acquire())
        .await
        .expect("handler must start")
        .expect("semaphore is open")
        .forget();
}

async fn wait_info(consumer: &mut PullConsumer, expected: impl Fn(&Info) -> bool) {
    timeout(Duration::from_secs(5), async {
        while !expected(consumer.info().await.expect("consumer info")) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("consumer info must reach the expected state");
}
