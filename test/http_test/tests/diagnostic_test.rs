use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use framework::exception::Exception;
use framework::http::Method;
use framework::log;
use framework::system::CancellationToken;
use framework::system::diagnostic;
use framework::web::request::Request;
use framework::web::response::Response;
use framework::web::router::Router;
use framework::web::server::HttpServer;
use framework::web::server::HttpServerConfig;
use framework_macro::e2e_test;
use http_test::TestServer;
use http_test::execute;
use http_test::http_client;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::time::sleep;
use tokio::time::timeout;

#[derive(Default)]
struct AppState {
    started: Notify,
    release: Notify,
}

async fn slow(state: &AppState, _request: Request) -> Result<Response, Exception> {
    log!(r#"waiting, body={{"password":"secret"}}"#);
    state.started.notify_one();
    state.release.notified().await;
    Ok(Response::text("done"))
}

#[e2e_test]
async fn in_flight_actions() -> Result<(), Exception> {
    let state = Arc::new(AppState::default());
    let mut server = TestServer::start(Router::state(Arc::clone(&state)).route(Method::GET, "/slow", slow)).await;
    // sys routes are served by their own server, as an app wires them
    let mut sys_server = TestServer::start(diagnostic::routes()).await;
    let client = http_client(false);

    let slow_client = Arc::clone(&client);
    let url = server.url("/slow");
    let slow_request = tokio::spawn(async move { execute(&slow_client, Method::GET, url).await });
    state.started.notified().await;

    // the test action and the request waiting in the handler, with what it has logged so far;
    // the handler is still being polled right after it signals, wait until it is suspended
    let deadline = Instant::now() + Duration::from_secs(2);
    let dump = loop {
        let response = execute(&client, Method::GET, sys_server.url("/_sys/action")).await?;
        let dump = response.text()?.to_owned();
        if dump.contains("[context] path=/slow") {
            break dump;
        }
        assert!(Instant::now() < deadline, "slow request must be suspended, dump={dump}");
        sleep(Duration::from_millis(10)).await;
    };
    let entry = dump
        .split("\n\n")
        .find(|entry| entry.contains("[context] path=/slow"))
        .unwrap_or_else(|| panic!("slow request must be in flight, dump={dump}"));
    assert!(entry.starts_with("# [in-flight] id="), "entry={entry}");
    assert!(entry.contains("kind=http, state=suspended, elapsed="), "entry={entry}");
    assert!(entry.contains(r#"waiting, body={"password":"**masked**"}"#), "entry={entry}");
    // the dump request is not listed, its action has finished before the body is pulled
    assert!(!dump.contains("path=/_sys/action"), "dump={dump}");

    state.release.notify_one();
    let response = slow_request.await.expect("slow request must not panic")?;
    assert_eq!(response.text()?, "done");

    // every thread with its stack, the thread serving the request is among them
    let response = execute(&client, Method::GET, sys_server.url("/_sys/thread")).await?;
    let dump = response.text()?;
    assert!(dump.starts_with("threads="), "dump={dump}");
    let serving = dump
        .split("\n\n")
        .find(|thread| thread.contains("framework::system::diagnostic::thread"))
        .unwrap_or_else(|| panic!("serving thread must be in dump, dump={dump}"));
    assert!(serving.starts_with("# [thread] id="), "thread={serving}");

    // the test starts no metrics collector, so only that the route is served
    let response = execute(&client, Method::GET, sys_server.url("/_sys/stats")).await?;
    assert_eq!(response.status, 200);

    // readings depend on the os, the process cpu usage and the runtime are always there
    let response = execute(&client, Method::GET, sys_server.url("/_sys/runtime")).await?;
    let dump = response.text()?;
    assert!(dump.starts_with("# cpu\n"), "dump={dump}");
    assert!(dump.contains("\nprocess_cpu_usage="), "dump={dump}");
    assert!(dump.contains("\n# runtime\nruntime_workers="), "dump={dump}");

    // not on the app server
    for path in ["/_sys/action", "/_sys/thread", "/_sys/stats", "/_sys/runtime"] {
        let response = execute(&client, Method::GET, server.url(path)).await?;
        assert_eq!(response.status, 404);
    }

    sys_server.shutdown().await;
    server.shutdown().await;

    sys_routes_on_non_loopback().await
}

async fn sys_routes_on_non_loopback() -> Result<(), Exception> {
    let listener = TcpListener::bind("0.0.0.0:0").await?;
    let server = HttpServer::new(HttpServerConfig::default());
    let server = tokio::spawn(server.start_with_listener(listener, diagnostic::routes(), CancellationToken::new()));

    let result = timeout(Duration::from_secs(1), server).await?;
    let panic = result.expect_err("server must not start").into_panic();
    let message = panic.downcast_ref::<String>().expect("panic must have a message");
    assert!(message.starts_with("/_sys/ routes must be served on loopback"), "message={message}");
    Ok(())
}
