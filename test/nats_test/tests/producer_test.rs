#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use framework::exception::Exception;
use framework::system::CancellationToken;
use framework_macro::e2e_test;
use framework_nats::Client;
use framework_nats::Subject;
use nats_test::SERVER;
use nats_test::STREAM;
use nats_test::TestMessage;
use nats_test::setup;
use nats_test::start_producer;
use tokio::io;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

const MESSAGES: i32 = 5000;

// the connection fails while messages wait for their acks: they are sent again, none is lost or stored twice;
// shutdown returns once the stream stored them, more than wait for an ack at once
#[e2e_test]
async fn producer() -> Result<(), Exception> {
    let durable = concat!(env!("CARGO_PKG_NAME"), "_producer");
    let subject: Subject<TestMessage> = Subject::new("nats_test.producer");
    let client = setup(durable).await;
    // only counts this subject, other tests use the same stream
    client.create_or_update_consumer(STREAM, durable, &[subject.name], true).await?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = listener.local_addr()?.to_string();
    let cut = Arc::new(AtomicBool::new(false));
    tokio::spawn(proxy(listener, Arc::clone(&cut)));

    let stop = CancellationToken::new();
    let (producer, delivery) = start_producer(Client::new(&url), &stop);
    for value in 0..MESSAGES {
        producer.send(&subject, &TestMessage { value })?;
    }
    let too_large: Subject<String> = Subject::new("nats_test.producer");
    let error = producer.send(&too_large, &"x".repeat(3 * 1024 * 1024)).unwrap_err();
    assert!(error.message.contains("message is too large"), "error={error}");
    stop.cancel();
    delivery.await.unwrap();

    assert!(cut.load(Ordering::Relaxed), "the proxy must have cut the connection");
    assert_eq!(client.consumer_info(STREAM, durable).await?.num_pending, MESSAGES as u64);
    assert!(producer.send(&subject, &TestMessage { value: 0 }).is_err(), "a stopped producer must reject a message");

    Ok(())
}

// forwards to the server, and closes the first connection that got 20KB of acks
async fn proxy(listener: TcpListener, cut: Arc<AtomicBool>) -> ! {
    loop {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut server = TcpStream::connect(SERVER).await.unwrap();
        let cut = Arc::clone(&cut);
        tokio::spawn(async move {
            let (mut client_reader, mut client_writer) = client.split();
            let (mut server_reader, mut server_writer) = server.split();
            let acks = async {
                let mut buf = [0_u8; 4096];
                let mut bytes = 0;
                while let Ok(count @ 1..) = server_reader.read(&mut buf).await {
                    bytes += count;
                    if bytes > 20_000 && !cut.swap(true, Ordering::Relaxed) {
                        return;
                    }
                    client_writer.write_all(&buf[..count]).await.unwrap();
                }
            };
            tokio::select! {
                () = acks => {}
                _ = io::copy(&mut client_reader, &mut server_writer) => {}
            }
        });
    }
}
