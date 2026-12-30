use std::time::Duration;
use std::time::Instant;

use framework::exception::Exception;
use framework::system::CancellationToken;
use framework_macro::e2e_test;
use framework_nats::Client;
use framework_nats::Subject;
use nats_test::TestMessage;
use nats_test::start_producer;
use tokio::net::TcpListener;

// connected to servers that never send their info, shutdown gives up after 10s, however many there are
#[e2e_test]
async fn producer_shutdown() -> Result<(), Exception> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let stop = CancellationToken::new();
    let (producer, delivery) = start_producer(Client::new(&format!("{address},{address},{address}")), &stop);
    let subject: Subject<TestMessage> = Subject::new("nats_test.producer_shutdown");
    producer.send(&subject, &TestMessage { value: 1 })?;

    let _silent = listener.accept().await?;
    let start = Instant::now();
    stop.cancel();
    delivery.await?;
    assert!(start.elapsed() < Duration::from_secs(11), "elapsed={:?}", start.elapsed());
    assert!(producer.send(&subject, &TestMessage { value: 2 }).is_err(), "a stopped producer must reject a message");
    Ok(())
}
