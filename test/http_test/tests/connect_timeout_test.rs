use std::time::Duration;

use framework::exception::Exception;
use framework::http::HttpClient;
use framework::http::HttpClientConfig;
use framework::http::Method;
use framework::http::RetryConfig;
use framework_macro::e2e_test;
use http_test::execute;
use tokio::join;
use tokio::net::TcpListener;
use tokio::time::timeout;

// the server accepts, but never answers the tls handshake; nothing was sent, so even a POST is retried
#[e2e_test]
async fn connect_timeout() -> Result<(), Exception> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("https://{}", listener.local_addr()?);
    let client = HttpClient::new(HttpClientConfig {
        connect_timeout: Duration::from_millis(50),
        retry: RetryConfig { max_attempts: 2, interval: Duration::from_millis(10) },
        ..Default::default()
    });

    let silent = async { (listener.accept().await, listener.accept().await) };
    let requests = async { join!(execute(&client, Method::POST, url), silent) };
    let (result, (first, second)) = timeout(Duration::from_secs(5), requests).await?;
    first?;
    second?;
    let Err(error) = result else { panic!("must time out") };
    let source = error.source.expect("must have the cause");
    assert_eq!(source.message, "http connect timeout");
    Ok(())
}
