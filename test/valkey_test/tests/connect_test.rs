#![cfg(test)]

use std::time::Duration;

use framework::exception::Exception;
use framework_macro::e2e_test;
use framework_valkey::Valkey;
use framework_valkey::ValkeyConfig;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::join;
use tokio::net::TcpListener;
use tokio::time::sleep;
use tokio::time::timeout;

// against a fake server, a live one does not reply these on request
#[e2e_test]
async fn connect() -> Result<(), Exception> {
    retry_until_server_accepts().await?;
    wait_until_server_loaded().await?;
    rejected_login_is_not_retried().await?;
    bounded_by_checkout_timeout().await
}

async fn retry_until_server_accepts() -> Result<(), Exception> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    drop(listener);

    let valkey = client(format!("valkey://{address}"));
    let server = async {
        sleep(Duration::from_millis(100)).await;
        let listener = TcpListener::bind(address).await.unwrap();
        reply(&listener, &[("HELLO", "+OK\r\n"), ("PING", "+PONG\r\n"), ("GET", "$5\r\nvalue\r\n")]).await;
    };
    let (value, ()) = timeout(Duration::from_secs(5), async { join!(valkey.get("key"), server) }).await?;
    assert_eq!(value?.as_deref(), Some("value"));
    Ok(())
}

async fn wait_until_server_loaded() -> Result<(), Exception> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let valkey = client(format!("valkey://{}", listener.local_addr()?));
    let replies = [
        ("HELLO", "+OK\r\n"),
        ("PING", "-LOADING Valkey is loading the dataset in memory\r\n"),
        ("PING", "+PONG\r\n"),
        ("GET", "$5\r\nvalue\r\n"),
    ];
    let requests = async { join!(valkey.get("key"), reply(&listener, &replies)) };
    let (value, ()) = timeout(Duration::from_secs(5), requests).await?;
    assert_eq!(value?.as_deref(), Some("value"));
    Ok(())
}

async fn rejected_login_is_not_retried() -> Result<(), Exception> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let valkey = client(format!("valkey://{}", listener.local_addr()?));
    let replies = [("HELLO", "-NOAUTH HELLO must be called with the client already authenticated\r\n")];
    // a retry comes after 1s
    let requests = async { join!(valkey.get("key"), reply(&listener, &replies)) };
    let (result, ()) = timeout(Duration::from_millis(900), requests).await?;
    assert!(result.unwrap_err().source.unwrap().message.contains("NOAUTH"));
    Ok(())
}

async fn bounded_by_checkout_timeout() -> Result<(), Exception> {
    // nothing listens on port 1
    let valkey = Valkey::new(ValkeyConfig {
        url: "valkey://127.0.0.1:1".to_owned(),
        checkout_timeout: Duration::from_millis(50),
        ..ValkeyConfig::default()
    });
    let error = timeout(Duration::from_millis(900), valkey.get("key")).await?.unwrap_err();
    assert_eq!(error.source.unwrap().message, "timeout");
    Ok(())
}

fn client(url: String) -> Valkey {
    Valkey::new(ValkeyConfig { url, ..ValkeyConfig::default() })
}

// accepts one connection, answers each command it expects
async fn reply(listener: &TcpListener, replies: &[(&str, &str)]) {
    let (mut stream, _) = listener.accept().await.unwrap();
    for (command, reply) in replies {
        let mut buf = [0; 1024];
        let size = stream.read(&mut buf).await.unwrap();
        let request = str::from_utf8(&buf[..size]).unwrap();
        assert!(request.contains(command), "command={command}, request={request}");
        stream.write_all(reply.as_bytes()).await.unwrap();
    }
}
