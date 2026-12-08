use std::sync::Arc;

use framework::api::ErrorResponse;
use framework::exception;
use framework::exception::ErrorCode;
use framework::exception::Exception;
use framework::exception::Severity;
use framework::http::APPLICATION_JSON;
use framework::http::HeaderName;
use framework::http::HeaderValue;
use framework::http::HttpClient;
use framework::http::HttpRequest;
use framework::http::Method;
use framework::http::StatusCode;
use framework::http::TEXT_HTML;
use framework::http::TEXT_PLAIN;
use framework::http::header;
use framework::json;
use framework::network::hostname;
use framework::web::error_code;
use framework::web::request::Request;
use framework::web::response::Response;
use framework::web::router::Router;
use framework_macro::integration_test;
use http_test::GreetRequest;
use http_test::GreetResponse;
use http_test::TestServer;
use http_test::execute;
use http_test::http_client;

const TEST_FAILURE: ErrorCode = ErrorCode::new("TEST_FAILURE");

struct AppState {
    prefix: &'static str,
}

async fn greet_query(state: Arc<AppState>, request: Request) -> Result<Response, Exception> {
    let request: GreetRequest = request.query()?;
    Response::json(&GreetResponse { greeting: format!("{}, {}", state.prefix, request.name) })
}

async fn greet_json(state: Arc<AppState>, mut request: Request) -> Result<Response, Exception> {
    let request: GreetRequest = request.json().await?;
    Response::json(&GreetResponse { greeting: format!("{}, {}", state.prefix, request.name) })
}

async fn echo(_state: Arc<AppState>, mut request: Request) -> Result<Response, Exception> {
    Ok(Response::text(request.text().await?))
}

async fn whoami(_state: Arc<AppState>, request: Request) -> Result<Response, Exception> {
    let session = request.cookie("session").unwrap_or_default();
    let agent = request.user_agent().unwrap_or_default();
    let query = request.query_string().unwrap_or_default();
    let peer_addr = HeaderValue::from_str(&request.peer_addr().to_string())?;
    let response = Response::text(format!("{}|{session}|{agent}|{query}", request.client_ip()))
        .header(HeaderName::from_static("x-peer-addr"), peer_addr)
        .header(HeaderName::from_static("x-host"), HeaderValue::from_str(&hostname())?);
    Ok(response)
}

// the request line and the raw body, for handlers that parse the body themselves
async fn inspect(_state: Arc<AppState>, mut request: Request) -> Result<Response, Exception> {
    let line = format!("{} {} {}", request.method(), request.path(), request.uri());
    let body = request.body().await?;
    Ok(Response::html(format!("<p>{line} {}</p>", body.len())))
}

async fn fail(_state: Arc<AppState>, _request: Request) -> Result<Response, Exception> {
    Err(exception!("expected failure", severity = Severity::Warn, code = TEST_FAILURE))
}

async fn panic(_state: Arc<AppState>, _request: Request) -> Result<Response, Exception> {
    panic!("expected panic")
}

async fn ping(_state: Arc<AppState>, _request: Request) -> Result<Response, Exception> {
    Ok(Response::empty())
}

async fn no_content(_state: Arc<AppState>, _request: Request) -> Result<Response, Exception> {
    Ok(Response::text("ignored").status(StatusCode::NO_CONTENT))
}

async fn error_responses(client: &HttpClient, server: &TestServer) -> Result<(), Exception> {
    let mut request = HttpRequest::new(Method::GET, server.url("/whoami"))?;
    let forwarded_for = HeaderName::from_static("x-forwarded-for");
    request.headers.append(&forwarded_for, HeaderValue::from_static("1.1.1.1"));
    request.headers.append(&forwarded_for, HeaderValue::from_static("108.0.0.1, 10.0.0.1"));
    let response = client.execute(request).await?;
    assert_eq!(response.status, 400);
    let error: ErrorResponse = json::from_json(response.text()?)?;
    assert_eq!(error.message, "duplicate header, name=x-forwarded-for");

    let mut request = HttpRequest::new(Method::GET, server.url("/whoami"))?;
    request.header(forwarded_for, "1.2.3, 10.0.0.1")?;
    let response = client.execute(request).await?;
    assert_eq!(response.status, 400);
    let error: ErrorResponse = json::from_json(response.text()?)?;
    assert_eq!(error.message, "invalid client ip address, value=1.2.3");

    for (path, body, message) in [
        ("/greet", "{", "failed to parse json body"),
        ("/greet", r#"{"name":42}"#, "failed to parse json body"),
        ("/greet", r#"{"name":"a\u0000"}"#, "json body must not contain NUL char"),
        ("/echo", &*"x".repeat(2048), "failed to read body, error=length limit exceeded"),
    ] {
        let mut request = HttpRequest::new(Method::POST, server.url(path))?;
        request.body(body.to_owned(), APPLICATION_JSON);
        let response = client.execute(request).await?;
        assert_eq!(response.status, 400);
        let error: ErrorResponse = json::from_json(response.text()?)?;
        assert_eq!(error.code, Some(error_code::BAD_REQUEST));
        assert_eq!(error.severity, Severity::Warn);
        assert_eq!(error.message, message);
    }

    let response = execute(client, Method::GET, server.url("/greet")).await?;
    assert_eq!(response.status, 400);
    let error: ErrorResponse = json::from_json(response.text()?)?;
    assert_eq!(error.message, "failed to parse query");

    let response = execute(client, Method::GET, server.url("/fail")).await?;
    assert_eq!(response.status, 500);
    let error: ErrorResponse = json::from_json(response.text()?)?;
    assert_eq!(error.code, Some(TEST_FAILURE));
    assert_eq!(error.severity.as_str(), "WARN");
    assert_eq!(error.message, "expected failure");

    let response = execute(client, Method::GET, server.url("/panic")).await?;
    assert_eq!(response.status, 500);
    let error: ErrorResponse = json::from_json(response.text()?)?;
    assert_eq!(error.message, "handler panicked, error=expected panic");
    Ok(())
}

#[integration_test]
async fn request_response() -> Result<(), Exception> {
    let router = Router::new()
        .merge(
            Router::state(Arc::new(AppState { prefix: "hello" }))
                .route(Method::GET, "/greet", greet_query)
                .route(Method::POST, "/greet", greet_json)
                .route(Method::POST, "/echo", echo)
                .route(Method::GET, "/whoami", whoami)
                .route(Method::POST, "/inspect", inspect)
                .route(Method::GET, "/fail", fail)
                .route(Method::GET, "/panic", panic)
                .route(Method::GET, "/no-content", no_content),
        )
        .merge(Router::state(Arc::new(AppState { prefix: "unused" })).route(Method::GET, "/ping", ping));
    let mut server = TestServer::start(router).await;
    let client = &http_client(false);

    let response = execute(client, Method::GET, server.url("/greet?name=world+%26+friends")).await?;
    assert_eq!(response.status, 200);
    assert_eq!(response.headers[header::CONTENT_TYPE], APPLICATION_JSON);
    let body: GreetResponse = json::from_json(response.text()?)?;
    assert_eq!(body.greeting, "hello, world & friends");

    // a non text `client` header is skipped in the context, the request still reaches the handler
    let mut request = HttpRequest::new(Method::GET, server.url("/greet?name=world"))?;
    request.headers.insert(
        HeaderName::from_static("client"),
        HeaderValue::from_bytes("café".as_bytes()).expect("header value must be valid"),
    );
    let body: GreetResponse = json::from_json(client.execute(request).await?.text()?)?;
    assert_eq!(body.greeting, "hello, world");

    let mut request = HttpRequest::new(Method::POST, server.url("/greet"))?;
    request.body(json::to_json(&GreetRequest { name: "世界".to_owned() })?, APPLICATION_JSON);
    let body: GreetResponse = json::from_json(client.execute(request).await?.text()?)?;
    assert_eq!(body.greeting, "hello, 世界");

    let mut request = HttpRequest::new(Method::POST, server.url("/echo"))?;
    request.body("hello\n世界".to_owned(), TEXT_PLAIN);
    let response = client.execute(request).await?;
    assert_eq!(response.headers[header::CONTENT_TYPE], TEXT_PLAIN);
    assert_eq!(response.text()?, "hello\n世界");

    let mut request = HttpRequest::new(Method::GET, server.url("/whoami?a=1&b"))?;
    request.header(header::COOKIE, "a=1; session=abc%20def")?;
    request.header(header::USER_AGENT, "test-agent")?;
    request.header(HeaderName::from_static("x-forwarded-for"), "108.0.0.1, 10.0.0.1")?;
    let response = client.execute(request).await?;
    // client ip comes from x-forwarded-for, peer addr is the tcp connection
    assert_eq!(response.headers["x-peer-addr"], "127.0.0.1");
    assert_eq!(response.headers["x-host"], hostname());
    assert_eq!(response.text()?, "108.0.0.1|abc def|test-agent|a=1&b");

    let mut request = HttpRequest::new(Method::POST, server.url("/inspect?a=1"))?;
    request.body("abc".to_owned(), HeaderValue::from_static("application/octet-stream"));
    let response = client.execute(request).await?;
    assert_eq!(response.headers[header::CONTENT_TYPE], TEXT_HTML);
    assert_eq!(response.text()?, "<p>POST /inspect /inspect?a=1 3</p>");

    error_responses(client, &server).await?;

    let response = execute(client, Method::GET, server.url("/ping")).await?;
    assert_eq!(response.status, 204);

    let response = execute(client, Method::HEAD, server.url("/greet?name=world")).await?;
    assert_eq!(response.status, 200);
    assert_eq!(response.headers[header::CONTENT_LENGTH], r#"{"greeting":"hello, world"}"#.len().to_string());
    assert!(response.body.is_empty());

    for h2c in [false, true] {
        let client = &http_client(h2c);
        let response = execute(client, Method::GET, server.url("/no-content")).await?;
        assert_eq!(response.status, 204);
        assert!(response.headers.get(header::CONTENT_LENGTH).is_none());
        assert!(response.body.is_empty());
    }

    let response = execute(client, Method::GET, server.url("/unknown")).await?;
    assert_eq!(response.status, 404);
    assert!(response.body.is_empty());

    let response = execute(client, Method::PUT, server.url("/greet")).await?;
    assert_eq!(response.status, 405);
    assert!(response.headers.get(header::ALLOW).is_none());

    server.shutdown().await;
    let result = execute(client, Method::GET, server.url("/health-check")).await;
    assert!(result.is_err(), "request succeeded after shutdown");
    Ok(())
}
