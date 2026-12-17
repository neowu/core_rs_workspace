use std::sync::Arc;
use std::time::Duration;

use framework::exception::Exception;
use framework::http::HttpClient;
use framework::http::HttpClientConfig;
use framework::http::Method;
use framework::http::RetryConfig;
use framework::http::header;
use framework::system::CancellationToken;
use framework::web::request::Request;
use framework::web::response::Response;
use framework::web::router::Router;
use framework::web::server::HttpServer;
use framework::web::server::HttpServerConfig;
use framework_macro::e2e_test;
use h2::client;
use http_test::TestServer;
use http_test::execute;
use http_test::http_client;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio::time::sleep;
use tokio::time::timeout;

async fn hello(_started: &Semaphore, _request: Request) -> Result<Response, Exception> {
    Ok(Response::text("hello"))
}

async fn slow(started: &Semaphore, _request: Request) -> Result<Response, Exception> {
    started.add_permits(1);
    sleep(Duration::from_millis(300)).await;
    Ok(Response::text("slow"))
}

#[e2e_test]
async fn shutdown() -> Result<(), Exception> {
    shutdown_delay().await?;
    retry_connection_refused().await
}

async fn shutdown_delay() -> Result<(), Exception> {
    let started = Arc::new(Semaphore::new(0));
    let router =
        Router::state(Arc::clone(&started)).route(Method::POST, "/hello", hello).route(Method::GET, "/slow", slow);
    let mut server = TestServer::start_with_shutdown_delay(router, Duration::from_secs(1)).await;
    let state_owners = Arc::strong_count(&started);
    let clients = [http_client(false), http_client(true)];

    // pooled connections are open before shutdown
    for client in &clients {
        let response = execute(client, Method::POST, server.url("/hello")).await?;
        assert_eq!(response.status, 200);
    }
    // raw h2 connection, to observe GOAWAY
    let stream = TcpStream::connect(server.url.trim_start_matches("http://")).await?;
    let (mut h2_sender, h2_connection) = client::handshake(stream).await.expect("h2 handshake failed");
    let h2_connection = tokio::spawn(h2_connection);

    let in_flight = clients.clone().map(|client| {
        let url = server.url("/slow");
        tokio::spawn(async move { execute(&client, Method::GET, url).await })
    });
    started.acquire_many(2).await.expect("semaphore closed").forget();
    assert_eq!(Arc::strong_count(&started), state_owners, "both in-flight requests borrow router state");

    server.begin_shutdown();
    // served as usual during the delay, connections stay open
    let request = http::Request::post(server.url("/hello")).body(()).expect("invalid request");
    let (response, _) = h2_sender.send_request(request, true).expect("failed to send h2 request");
    let mut body = response.await.expect("h2 request failed").into_body();
    while let Some(chunk) = body.data().await {
        chunk.expect("failed to read h2 body");
    }
    for client in &clients {
        let response = execute(client, Method::POST, server.url("/hello")).await?;
        assert_eq!(response.text()?, "hello");
        assert_eq!(response.headers.get(header::CONNECTION), None);
        let response = execute(client, Method::GET, server.url("/health-check")).await?;
        assert_eq!(response.status, 200);
    }
    for request in in_flight {
        let response = request.await.expect("in flight request panicked")?;
        assert_eq!(response.text()?, "slow");
    }
    assert!(!h2_connection.is_finished(), "h2 connection closed during shutdown delay");

    server.shutdown().await;
    // idle connections are closed by drain, GOAWAY on h2
    timeout(Duration::from_millis(500), h2_connection)
        .await
        .expect("h2 connection not closed by GOAWAY")
        .expect("h2 connection panicked")
        .expect("h2 connection failed");
    let result = execute(&clients[0], Method::GET, server.url("/health-check")).await;
    assert!(result.is_err(), "request succeeded after shutdown");
    Ok(())
}

async fn retry_connection_refused() -> Result<(), Exception> {
    // free port, nothing listens on it until the server below starts
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    drop(listener);

    let client = HttpClient::new(HttpClientConfig {
        retry: RetryConfig { max_attempts: 3, interval: Duration::from_millis(200) },
        ..Default::default()
    });
    let url = format!("http://{addr}/hello");
    let request = tokio::spawn(async move { execute(&client, Method::POST, url).await });

    sleep(Duration::from_millis(100)).await;
    let router = Router::state(Arc::new(Semaphore::new(0))).route(Method::POST, "/hello", hello);
    let listener = TcpListener::bind(addr).await?;
    let shutdown_signal = CancellationToken::new();
    let server = HttpServer::new(HttpServerConfig::default());
    let server = tokio::spawn(server.start_with_listener(listener, router.into(), shutdown_signal.clone()));

    let response = request.await.expect("request panicked")?;
    assert_eq!(response.text()?, "hello");
    shutdown_signal.cancel();
    server.await.expect("http server task failed");
    Ok(())
}
