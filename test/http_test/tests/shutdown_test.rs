use std::sync::Arc;
use std::time::Duration;

use framework::exception::Exception;
use framework::http::HeaderValue;
use framework::http::Method;
use framework::http::header;
use framework::web::request::Request;
use framework::web::response::Response;
use framework::web::router::Router;
use framework_macro::integration_test;
use h2::client;
use http_test::TestServer;
use http_test::execute;
use http_test::http_client;
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio::time::sleep;
use tokio::time::timeout;

async fn hello(_started: Arc<Semaphore>, _request: Request) -> Result<Response, Exception> {
    Ok(Response::text("hello"))
}

async fn slow(started: Arc<Semaphore>, _request: Request) -> Result<Response, Exception> {
    started.add_permits(1);
    sleep(Duration::from_millis(300)).await;
    Ok(Response::text("slow"))
}

#[integration_test]
async fn shutdown_delay() -> Result<(), Exception> {
    let started = Arc::new(Semaphore::new(0));
    let router =
        Router::state(Arc::clone(&started)).route(Method::POST, "/hello", hello).route(Method::GET, "/slow", slow);
    let mut server = TestServer::start_with_shutdown_delay(router, Duration::from_secs(1)).await;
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

    server.begin_shutdown();
    // the request is served, then the server closes the connection; requests below prove it is not by drain
    let request = http::Request::post(server.url("/hello")).body(()).expect("invalid request");
    let (response, _) = h2_sender.send_request(request, true).expect("failed to send h2 request");
    let mut body = response.await.expect("h2 request failed").into_body();
    while let Some(chunk) = body.data().await {
        chunk.expect("failed to read h2 body");
    }
    timeout(Duration::from_millis(500), h2_connection)
        .await
        .expect("h2 connection not closed by GOAWAY")
        .expect("h2 connection panicked")
        .expect("h2 connection failed");

    for (client, h2c) in clients.iter().zip([false, true]) {
        // served as usual, the pooled connection is closed by the first request, the next one reconnects
        for _ in 0..2 {
            let response = execute(client, Method::POST, server.url("/hello")).await?;
            assert_eq!(response.text()?, "hello");
            let connection = response.headers.get(header::CONNECTION).map(HeaderValue::as_bytes);
            assert_eq!(connection, if h2c { None } else { Some(b"close".as_slice()) });
        }
        let response = execute(client, Method::GET, server.url("/health-check")).await?;
        assert_eq!(response.status, 200);
    }
    // requests in flight on a closing connection complete
    for request in in_flight {
        let response = request.await.expect("in flight request panicked")?;
        assert_eq!(response.text()?, "slow");
    }
    server.shutdown().await;
    let result = execute(&clients[0], Method::GET, server.url("/health-check")).await;
    assert!(result.is_err(), "request succeeded after shutdown");
    Ok(())
}
