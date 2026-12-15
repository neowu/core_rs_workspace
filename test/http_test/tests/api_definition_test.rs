use std::sync::Arc;
use std::sync::Mutex;

use framework::api::ApiDefinition;
use framework::exception::Exception;
use framework::http::APPLICATION_JSON;
use framework::http::Method;
use framework::http::header;
use framework::system::diagnostic;
use framework::web::router::Router;
use framework_macro::ApiType;
use framework_macro::Validate;
use framework_macro::api;
use framework_macro::integration_test;
use http_test::GreetRequest;
use http_test::GreetResponse;
use http_test::TestServer;
use http_test::execute;
use http_test::http_client;
use serde::Deserialize;
use serde::Serialize;

#[derive(Debug, Serialize, Deserialize, ApiType)]
enum Status {
    #[serde(rename = "ACTIVE")]
    Active,
    Inactive,
}

#[derive(Debug, Serialize, Deserialize, Validate, ApiType)]
struct SearchRequest {
    #[length(min = 1, max = 20)]
    keyword: String,
    #[range(min = 1, max = 100)]
    limit: Option<i32>,
    #[serde(rename = "statusFilter")]
    status: Vec<Status>,
}

#[api]
trait GreetingService {
    #[post]
    #[path("/api/search")]
    async fn search(&self, request: SearchRequest) -> Result<Vec<GreetResponse>, Exception>;

    #[get]
    #[path("/api/greet")]
    async fn greet(&self, request: GreetRequest) -> Result<GreetResponse, Exception>;

    #[get]
    #[path("/api/ping")]
    async fn ping(&self) -> Result<(), Exception>;
}

const EXPECTED: &str = concat!(
    r#"{"app":"http_test","services":[{"name":"GreetingService","operations":["#,
    r#"{"name":"greet","protocol":"http","method":"GET","path":"/api/greet","request":{"kind":"ref","name":"GreetRequest"},"response":{"kind":"ref","name":"GreetResponse"}},"#,
    r#"{"name":"ping","protocol":"http","method":"GET","path":"/api/ping","request":null,"response":null},"#,
    r#"{"name":"search","protocol":"http","method":"POST","path":"/api/search","request":{"kind":"ref","name":"SearchRequest"},"response":{"kind":"list","item":{"kind":"ref","name":"GreetResponse"}}}]}],"#,
    r#""consumes":[],"jobs":[],"types":["#,
    r#"{"kind":"struct","name":"GreetRequest","fields":[{"name":"name","type":{"kind":"primitive","name":"String"},"constraints":{"not_blank":true}}]},"#,
    r#"{"kind":"struct","name":"GreetResponse","fields":[{"name":"greeting","type":{"kind":"primitive","name":"String"}}]},"#,
    r#"{"kind":"struct","name":"SearchRequest","fields":["#,
    r#"{"name":"keyword","type":{"kind":"primitive","name":"String"},"constraints":{"min_length":1,"max_length":20}},"#,
    r#"{"name":"limit","type":{"kind":"option","item":{"kind":"primitive","name":"i32"}},"constraints":{"min":1,"max":100}},"#,
    r#"{"name":"statusFilter","type":{"kind":"list","item":{"kind":"ref","name":"Status"}}}]},"#,
    r#"{"kind":"enum","name":"Status","values":["ACTIVE","Inactive"]}]}"#,
);

struct GreetingServiceImpl;

impl GreetingService for GreetingServiceImpl {
    async fn search(&self, _request: SearchRequest) -> Result<Vec<GreetResponse>, Exception> {
        Ok(vec![])
    }

    async fn greet(&self, request: GreetRequest) -> Result<GreetResponse, Exception> {
        Ok(GreetResponse { greeting: request.name })
    }

    async fn ping(&self) -> Result<(), Exception> {
        Ok(())
    }
}

#[integration_test]
async fn api_definition() -> Result<(), Exception> {
    // as `System::add_api` does, the services routed on the app router are what `/_sys/api` lists
    let app: Router = GreetingService::route(Arc::new(GreetingServiceImpl)).into();
    let mut definition = ApiDefinition::new("http_test");
    app.api()(&mut definition);

    let mut sys_server = TestServer::start(diagnostic::api_routes(Arc::new(Mutex::new(definition)))).await;
    let client = http_client(false);

    let response = execute(&client, Method::GET, sys_server.url("/_sys/api")).await?;
    assert_eq!(response.status, 200);
    assert_eq!(response.headers[header::CONTENT_TYPE], APPLICATION_JSON);
    assert_eq!(response.text()?, EXPECTED);

    sys_server.shutdown().await;
    Ok(())
}
