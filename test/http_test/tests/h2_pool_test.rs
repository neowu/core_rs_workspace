use std::iter::repeat_with;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use framework::exception::Exception;
use framework::http::Method;
use framework_macro::e2e_test;
use futures::future::try_join_all;
use h2::server;
use http::Response;
use http_test::execute;
use http_test::http_client;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::Barrier;
use tokio::time::sleep;
use tokio::time::timeout;

const BURST: usize = 4;

#[derive(Default)]
struct Connections {
    opened: AtomicUsize,
    closed: AtomicUsize,
}

// the first request of a connection waits for those of the whole burst, so that each has to connect
async fn serve(stream: TcpStream, burst: Arc<Barrier>) -> Result<(), h2::Error> {
    let mut connection = server::handshake(stream).await?;
    let mut first = true;
    while let Some(request) = connection.accept().await {
        let (_request, mut respond) = request?;
        if first {
            burst.wait().await;
            first = false;
        }
        respond.send_response(Response::new(()), true)?;
    }
    Ok(())
}

// requests racing on an empty pool each connect, only one connection is kept
#[e2e_test]
async fn h2_pool() -> Result<(), Exception> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let connections = Arc::new(Connections::default());
    let server_connections = Arc::clone(&connections);
    let server = tokio::spawn(async move {
        let burst = Arc::new(Barrier::new(BURST));
        while let Ok((stream, _)) = listener.accept().await {
            server_connections.opened.fetch_add(1, Ordering::SeqCst);
            let (connections, burst) = (Arc::clone(&server_connections), Arc::clone(&burst));
            tokio::spawn(async move {
                let _result = serve(stream, burst).await;
                connections.closed.fetch_add(1, Ordering::SeqCst);
            });
        }
    });

    let client = http_client(true);
    try_join_all(repeat_with(|| execute(&client, Method::GET, url.clone())).take(BURST)).await?;
    assert_eq!(connections.opened.load(Ordering::SeqCst), BURST);

    timeout(Duration::from_secs(1), async {
        while connections.closed.load(Ordering::SeqCst) < BURST - 1 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("extra connections must be closed");

    execute(&client, Method::GET, url).await?;
    assert_eq!(connections.opened.load(Ordering::SeqCst), BURST);
    assert_eq!(connections.closed.load(Ordering::SeqCst), BURST - 1);
    server.abort();
    Ok(())
}
