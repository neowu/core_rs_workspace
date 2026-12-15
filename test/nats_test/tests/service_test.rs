use std::sync::Arc;
use std::time::Duration;

use framework::exception;
use framework::exception::ErrorCode;
use framework::exception::Exception;
use framework::exception::Severity;
use framework::log;
use framework::system::CancellationToken;
use framework::validate::error_code::VALIDATION_ERROR;
use framework_macro::ApiType;
use framework_macro::Validate;
use framework_macro::integration_test;
use framework_macro::nats_api;
use framework_nats::error_code::NATS_NO_RESPONDERS;
use framework_nats::service::ServiceConfig;
use nats_test::client;
use serde::Deserialize;
use serde::Serialize;
use tokio::time::sleep;

const TEST_FAILURE: ErrorCode = ErrorCode::new("TEST_FAILURE");

#[derive(Serialize, Deserialize, Debug, Validate, ApiType)]
struct GreetRequest {
    #[not_blank]
    name: String,
}

#[derive(Serialize, Deserialize, Debug, ApiType)]
struct GreetResponse {
    greeting: String,
}

#[nats_api]
trait GreetingService {
    #[subject = "api.nats_test.greet"]
    async fn greet(&self, request: GreetRequest) -> Result<GreetResponse, Exception>;

    #[subject = "api.nats_test.ping"]
    async fn ping(&self) -> Result<(), Exception>;

    #[subject = "api.nats_test.fail"]
    async fn fail(&self) -> Result<(), Exception>;
}

struct GreetingServiceImpl;

impl GreetingService for GreetingServiceImpl {
    async fn greet(&self, request: GreetRequest) -> Result<GreetResponse, Exception> {
        log::trace();
        Ok(GreetResponse { greeting: format!("hello, {}", request.name) })
    }

    async fn ping(&self) -> Result<(), Exception> {
        Ok(())
    }

    async fn fail(&self) -> Result<(), Exception> {
        Err(exception!(severity = Warn, code = TEST_FAILURE, "expected failure"))
    }
}

#[integration_test]
async fn service() -> Result<(), Exception> {
    let nats_client = client().await;

    // the test drives shutdown itself, System only cancels on a signal
    let shutdown_signal = CancellationToken::new();
    let service =
        GreetingService::service(nats_client.clone(), Arc::new(GreetingServiceImpl), ServiceConfig::default());
    let service = tokio::spawn(service.start(shutdown_signal.clone()));

    let client = Arc::new(GreetingServiceClient::new(nats_client.clone()));
    wait_until_started(&client).await;

    // request/response
    let response = client.greet(GreetRequest { name: "world".to_owned() }).await?;
    assert_eq!(response.greeting, "hello, world");

    // request is validated before calling the service
    let error = client.greet(GreetRequest { name: " ".to_owned() }).await.unwrap_err();
    assert_eq!(error.severity, Severity::Warn);
    assert_eq!(error.code, Some(VALIDATION_ERROR));
    assert!(error.message.contains("name must not be blank"), "message={}", error.message);

    // both request and response can be ()
    client.ping().await?;

    // exception is propagated back to the client, with severity and code
    let error = client.fail().await.unwrap_err();
    assert_eq!(error.severity, Severity::Warn);
    assert_eq!(error.code, Some(TEST_FAILURE));
    assert!(error.message.contains("expected failure"), "message={}", error.message);

    // service unsubscribes on shutdown, requests are rejected right away
    shutdown_signal.cancel();
    service.await.unwrap();

    let error = client.ping().await.unwrap_err();
    assert_eq!(error.code, Some(NATS_NO_RESPONDERS));

    Ok(())
}

// the service subscribes after start() is spawned, requests before that get no responders
async fn wait_until_started(client: &GreetingServiceClient) {
    for _ in 0..100 {
        if client.ping().await.is_ok() {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
    panic!("service did not start");
}
