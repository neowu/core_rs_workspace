use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use framework::exception::Exception;
use framework::http::Method;
use framework::web::request::Request;
use framework::web::response::Response;
use framework::web::router::Router;
use framework_macro::e2e_test;
use h2::Reason;
use h2::client;
use http_test::TestServer;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio::time::sleep;
use tokio::time::timeout;

struct Handlers {
    started: Semaphore,
    release: Semaphore,
    completed: AtomicUsize,
}

async fn wait(handlers: &Handlers, _request: Request) -> Result<Response, Exception> {
    handlers.started.add_permits(1);
    handlers.release.acquire().await.expect("semaphore closed").forget();
    // still running once the server has nothing else to wait for
    sleep(Duration::from_millis(100)).await;
    handlers.completed.fetch_add(1, Ordering::Relaxed);
    Ok(Response::text("done"))
}

async fn wait_started(handlers: &Handlers) {
    let started = timeout(Duration::from_secs(5), handlers.started.acquire()).await;
    started.expect("handler did not start").expect("semaphore closed").forget();
}

async fn connect(server: &TestServer) -> Result<TcpStream, Exception> {
    Ok(TcpStream::connect(server.url.trim_start_matches("http://")).await?)
}

async fn http1_close(server: &TestServer, handlers: &Handlers) -> Result<(), Exception> {
    let mut stream = connect(server).await?;
    stream.write_all(b"GET /wait HTTP/1.1\r\nhost: localhost\r\n\r\n").await?;
    wait_started(handlers).await;
    Ok(())
}

// resets only the stream, or closes the connection without a reset
async fn http2_disconnect(server: &TestServer, handlers: &Handlers, reset: bool) -> Result<(), Exception> {
    let (mut sender, connection) = client::handshake(connect(server).await?).await.expect("h2 handshake failed");
    let connection = tokio::spawn(connection);
    let request = http::Request::get(server.url("/wait")).body(()).expect("invalid request");
    let (response, mut stream) = sender.send_request(request, true).expect("failed to send h2 request");
    wait_started(handlers).await;
    if reset {
        stream.send_reset(Reason::CANCEL);
        let error = response.await.expect_err("request succeeded after reset");
        assert_eq!(error.reason(), Some(Reason::CANCEL));
        // the reset is written by the connection task
        sleep(Duration::from_millis(100)).await;
    }
    connection.abort();
    Ok(())
}

#[e2e_test]
async fn handler_completes_after_disconnect() -> Result<(), Exception> {
    let handlers =
        Arc::new(Handlers { started: Semaphore::new(0), release: Semaphore::new(0), completed: AtomicUsize::new(0) });
    let mut server = TestServer::start(Router::state(Arc::clone(&handlers)).route(Method::GET, "/wait", wait)).await;

    http1_close(&server, &handlers).await?;
    http2_disconnect(&server, &handlers, true).await?;
    http2_disconnect(&server, &handlers, false).await?;
    // for the server to see the clients are gone
    sleep(Duration::from_millis(200)).await;

    server.begin_shutdown();
    sleep(Duration::from_millis(100)).await;
    handlers.release.add_permits(3);
    server.shutdown().await;
    assert_eq!(handlers.completed.load(Ordering::Relaxed), 3, "shutdown waits for every handler to complete");
    Ok(())
}
