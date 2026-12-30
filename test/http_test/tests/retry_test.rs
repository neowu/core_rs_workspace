use std::future::pending;
use std::time::Duration;

use framework::exception::Exception;
use framework::http::HttpClient;
use framework::http::HttpClientConfig;
use framework::http::HttpResponse;
use framework::http::Method;
use framework::http::RetryConfig;
use framework::http::error_code::HTTP_REQUEST_FAILED;
use framework_macro::e2e_test;
use http_test::execute;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpListener;

const OK: &str = "HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nhello";
const PARTIAL_OK: &str = "HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nh";
const UNAVAILABLE: &str = "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 4\r\n\r\nbusy";
const PARTIAL_UNAVAILABLE: &str = "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 4\r\n\r\nb";

#[derive(Clone, Copy)]
enum Then {
    Close,
    Silent,
}

// each connection gets the next response, only to its first request; returns how many were opened
async fn call(
    method: Method,
    responses: [&'static str; 2],
    then: Then,
) -> Result<(Result<HttpResponse, Exception>, usize), Exception> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let client = HttpClient::new(HttpClientConfig {
        timeout: Duration::from_millis(200),
        retry: RetryConfig { max_attempts: 2, interval: Duration::from_millis(10) },
        ..Default::default()
    });

    let mut opened = 0;
    let mut silent = vec![];
    let server = async {
        for response in responses {
            let (mut stream, _) = listener.accept().await?;
            opened += 1;
            let _bytes = stream.read(&mut [0; 1024]).await?;
            stream.write_all(response.as_bytes()).await?;
            if matches!(then, Then::Silent) {
                silent.push(stream);
            }
        }
        pending::<Result<(), Exception>>().await
    };
    let result = tokio::select! {
        result = execute(&client, method, url) => result,
        result = server => return Err(result.expect_err("server only ends on error")),
    };
    Ok((result, opened))
}

#[e2e_test]
async fn retry() -> Result<(), Exception> {
    // the body is part of the attempt, truncated or stalled
    for then in [Then::Close, Then::Silent] {
        let (result, opened) = call(Method::GET, [PARTIAL_OK, OK], then).await?;
        assert_eq!(result?.text()?, "hello");
        assert_eq!(opened, 2);

        // the server has executed it
        let (result, opened) = call(Method::POST, [PARTIAL_OK, OK], then).await?;
        let Err(error) = result else { panic!("must fail") };
        assert_eq!(error.code, Some(HTTP_REQUEST_FAILED));
        assert_eq!(opened, 1);
    }

    // retried on a new connection, without waiting for the body
    for response in [UNAVAILABLE, PARTIAL_UNAVAILABLE] {
        let (result, opened) = call(Method::POST, [response, OK], Then::Silent).await?;
        assert_eq!(result?.text()?, "hello");
        assert_eq!(opened, 2);
    }

    // the last response is returned with its body
    let (result, opened) = call(Method::POST, [UNAVAILABLE, UNAVAILABLE], Then::Silent).await?;
    let response = result?;
    assert_eq!(response.status, 503);
    assert_eq!(response.text()?, "busy");
    assert_eq!(opened, 2);
    Ok(())
}
