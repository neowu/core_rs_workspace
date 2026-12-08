use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::time::Duration;

use framework::api::ErrorResponse;
use framework::exception;
use framework::exception::ErrorCode;
use framework::exception::Exception;
use framework::exception::Severity;
use framework::http::APPLICATION_JSON;
use framework::http::HttpClient;
use framework::http::HttpClientConfig;
use framework::http::Method;
use framework::http::RetryConfig;
use framework::http::StatusCode;
use framework::http::error_code::HTTP_REQUEST_FAILED;
use framework::http::header;
use framework::json;
use framework::validate::error_code::VALIDATION_ERROR;
use framework::web::request::Request;
use framework::web::response::Response;
use framework::web::router::Router;
use framework_macro::api;
use framework_macro::integration_test;
use http_test::GreetRequest;
use http_test::GreetResponse;
use http_test::TestServer;
use http_test::execute;
use http_test::http_client;

const TEST_FAILURE: ErrorCode = ErrorCode::new("TEST_FAILURE");

#[api]
trait GreetingService {
    #[get]
    #[path("/api/greet")]
    async fn greet(&self, request: GreetRequest) -> Result<GreetResponse, Exception>;

    #[post]
    #[path("/api/greet")]
    async fn create(&self, request: GreetRequest) -> Result<GreetResponse, Exception>;

    #[put]
    #[path("/api/greet")]
    async fn update(&self, request: GreetRequest) -> Result<GreetResponse, Exception>;

    #[get]
    #[path("/api/ping")]
    async fn ping(&self) -> Result<(), Exception>;

    #[post]
    #[path("/api/fail")]
    async fn fail(&self) -> Result<(), Exception>;
}

struct GreetingServiceImpl;

impl GreetingService for GreetingServiceImpl {
    async fn greet(&self, request: GreetRequest) -> Result<GreetResponse, Exception> {
        Ok(GreetResponse { greeting: format!("hello, {}", request.name) })
    }

    async fn create(&self, request: GreetRequest) -> Result<GreetResponse, Exception> {
        Ok(GreetResponse { greeting: format!("created, {}", request.name) })
    }

    async fn update(&self, request: GreetRequest) -> Result<GreetResponse, Exception> {
        Ok(GreetResponse { greeting: format!("updated, {}", request.name) })
    }

    async fn ping(&self) -> Result<(), Exception> {
        Ok(())
    }

    async fn fail(&self) -> Result<(), Exception> {
        Err(exception!("expected failure", severity = Severity::Warn, code = TEST_FAILURE))
    }
}

#[integration_test]
async fn api() -> Result<(), Exception> {
    let mut server = TestServer::start(GreetingService::route(Arc::new(GreetingServiceImpl))).await;
    let http1 = http_client(false);
    let client = GreetingServiceClient::new(Arc::clone(&http1), server.url.clone());

    let response = client.greet(GreetRequest { name: "world & 世界 + ?".to_owned() }).await?;
    assert_eq!(response.greeting, "hello, world & 世界 + ?");
    let response = client.create(GreetRequest { name: "world".to_owned() }).await?;
    assert_eq!(response.greeting, "created, world");
    let response = client.update(GreetRequest { name: "world".to_owned() }).await?;
    assert_eq!(response.greeting, "updated, world");
    client.ping().await?;

    let response = execute(&http1, Method::GET, server.url("/api/ping")).await?;
    assert_eq!(response.status, 204);
    assert!(response.body.is_empty(), "unit response must have an empty body");

    // request is validated before calling the service
    let error = client.update(GreetRequest { name: " ".to_owned() }).await.unwrap_err();
    assert_eq!(error.severity, Severity::Warn);
    assert_eq!(error.code, Some(VALIDATION_ERROR));
    assert!(error.message.contains("status=400"), "message={}", error.message);
    assert!(error.message.contains("name must not be blank"), "message={}", error.message);

    let error = client.fail().await.unwrap_err();
    assert_eq!(error.severity, Severity::Warn);
    assert_eq!(error.code, Some(TEST_FAILURE));
    assert!(error.message.contains("status=500"), "message={}", error.message);
    assert!(error.message.contains("expected failure"), "message={}", error.message);

    let response = execute(&http1, Method::POST, server.url("/api/fail")).await?;
    assert_eq!(response.status, 500);
    assert_eq!(response.headers[header::CONTENT_TYPE], APPLICATION_JSON);
    let error: ErrorResponse = json::from_json(response.text()?)?;
    assert_eq!(error.severity, Severity::Warn);
    assert_eq!(error.code, Some(TEST_FAILURE));
    assert_eq!(error.message, "expected failure");

    let missing_client = GreetingServiceClient::new(Arc::clone(&http1), format!("{}/unknown", server.url));
    let error = missing_client.ping().await.unwrap_err();
    assert!(error.message.contains("status=404"), "message={}", error.message);

    server.shutdown().await;
    let error = client.ping().await.unwrap_err();
    assert_eq!(error.code, Some(HTTP_REQUEST_FAILED));

    retry().await
}

async fn unavailable_twice(attempts: Arc<AtomicU32>, mut request: Request) -> Result<Response, Exception> {
    if attempts.fetch_add(1, Ordering::Relaxed) < 2 {
        return Ok(Response::empty().status(StatusCode::SERVICE_UNAVAILABLE));
    }
    let request: GreetRequest = request.json().await?;
    Response::json(&GreetResponse { greeting: format!("created, {}", request.name) })
}

async fn retry() -> Result<(), Exception> {
    for h2c in [false, true] {
        let attempts = Arc::new(AtomicU32::new(0));
        let router = Router::state(Arc::clone(&attempts)).route(Method::POST, "/api/greet", unavailable_twice);
        let mut server = TestServer::start(router).await;
        let http_client = Arc::new(HttpClient::new(HttpClientConfig {
            timeout: Duration::from_secs(2),
            retry: RetryConfig { max_attempts: 3, interval: Duration::from_millis(10) },
            prefer_http2: h2c,
            ..Default::default()
        }));

        // 503 is retried for non idempotent method
        let client = GreetingServiceClient::new(http_client, server.url.clone());
        let response = client.create(GreetRequest { name: "world".to_owned() }).await?;
        assert_eq!(response.greeting, "created, world");
        assert_eq!(attempts.load(Ordering::Relaxed), 3);

        server.shutdown().await;
    }
    Ok(())
}
