#![cfg(target_os = "linux")]

use std::fs;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use framework::exception::Exception;
use framework_macro::e2e_test;
use framework_valkey::pipelined::PipelinedConfig;
use framework_valkey::pipelined::PipelinedValkey;
use framework_valkey::pipelined::Transport;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::time::sleep;

const TRANSPORTS: [Transport; 3] = [Transport::IoUring, Transport::Epoll, Transport::Tokio];

// what a live server does not do on request, so the test plays the server
#[derive(Clone, Copy)]
enum Server {
    Silent,
    Close,
    ExtraReply,
}

fn client(transport: Transport, port: u16) -> PipelinedValkey {
    PipelinedValkey::new(PipelinedConfig {
        url: format!("valkey://127.0.0.1:{port}"),
        timeout: Duration::from_millis(300),
        transport,
        ..PipelinedConfig::default()
    })
}

#[e2e_test]
async fn pipelined_failure() -> Result<(), Exception> {
    let threads = io_threads();
    for transport in TRANSPORTS {
        let error = client(transport, 1).get("key").await.unwrap_err();
        assert!(error.message.contains("Connection refused"), "{}", error.message);

        assert_failure(transport, Server::Silent, "command timed out").await?;
        assert_failure(transport, Server::Close, "connection closed by server").await?;
        extra_reply(transport).await?;
    }
    // a dropped client ends its thread, and with it the ring and the connections
    sleep(Duration::from_millis(500)).await;
    assert_eq!(io_threads(), threads);
    Ok(())
}

async fn start(server: Server) -> Result<(JoinHandle<()>, u16, Arc<AtomicUsize>), Exception> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let accepted = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&accepted);
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.expect("accept");
            count.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(serve(stream, server));
        }
    });
    Ok((server, port, accepted))
}

// a reply nobody waits for would be read as the reply of the next command, so the connection is not used again
async fn extra_reply(transport: Transport) -> Result<(), Exception> {
    let (server, port, accepted) = start(Server::ExtraReply).await?;
    let valkey = client(transport, port);
    for connections in 1..=3 {
        assert_eq!(valkey.get("key").await?, Some(b"A".to_vec()));
        assert_eq!(accepted.load(Ordering::Relaxed), connections);
        sleep(Duration::from_millis(20)).await;
    }
    server.abort();
    Ok(())
}

async fn assert_failure(transport: Transport, server: Server, message: &str) -> Result<(), Exception> {
    let (server, port, _) = start(server).await?;
    let valkey = client(transport, port);
    // twice, the second pair needs a new connection
    for _ in 0..2 {
        let start = Instant::now();
        let (first, second) = tokio::join!(valkey.get("first"), valkey.get("second"));
        for error in [first.expect_err("no reply"), second.expect_err("no reply")] {
            assert!(error.message.contains(message), "transport={transport:?}, message={}", error.message);
        }
        assert!(start.elapsed() < Duration::from_millis(600), "elapsed={:?}", start.elapsed());
    }
    server.abort();
    Ok(())
}

async fn serve(mut stream: TcpStream, server: Server) {
    let mut buf = [0; 4096];
    let _read = stream.read(&mut buf).await.expect("hello");
    stream.write_all(b"%0\r\n").await.expect("hello reply");
    let _read = stream.read(&mut buf).await.expect("command");
    match server {
        Server::Silent => sleep(Duration::from_mins(1)).await,
        Server::Close => {}
        Server::ExtraReply => {
            stream.write_all(b"+A\r\n+B\r\n").await.expect("replies");
            sleep(Duration::from_mins(1)).await;
        }
    }
}

fn io_threads() -> usize {
    let threads = fs::read_dir("/proc/self/task").expect("threads").flatten();
    let names = threads.filter_map(|thread| fs::read_to_string(thread.path().join("comm")).ok());
    names.filter(|name| name.starts_with("valkey-")).count()
}
