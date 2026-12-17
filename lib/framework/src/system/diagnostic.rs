use std::sync::Arc;
use std::sync::Mutex;

use bytes::Bytes;
use http::Method;

use crate::api::ApiDefinition;
use crate::exception::Exception;
use crate::http::APPLICATION_JSON;
use crate::http::TEXT_PLAIN;
use crate::json;
use crate::log::inflight;
use crate::metrics;
use crate::runtime;
use crate::web::request::Request;
use crate::web::response::Response;
use crate::web::router::Router;

async fn action(_state: Arc<()>, _request: Request) -> Result<Response, Exception> {
    Ok(Response::chunks(inflight::dump().map(Bytes::from), TEXT_PLAIN))
}

// not spawn_blocking, the dump has to work when the blocking pool is stuck
async fn thread(_state: Arc<()>, _request: Request) -> Result<Response, Exception> {
    Ok(Response::text(runtime::thread::dump()))
}

async fn stats(_state: Arc<()>, _request: Request) -> Result<Response, Exception> {
    Ok(Response::text(metrics::dump()))
}

async fn runtime(_state: Arc<()>, _request: Request) -> Result<Response, Exception> {
    Ok(Response::text(runtime::dump().await))
}

async fn api(definition: Arc<Mutex<ApiDefinition>>, _request: Request) -> Result<Response, Exception> {
    let json = json::to_json(&*definition.lock().expect("api definition lock must not be poisoned"))?;
    Ok(Response::bytes(Bytes::from(json), APPLICATION_JSON))
}

/// `GET /_sys/api`, what the app serves and consumes, see spec/api_definition.md.
// lint: expect(unused_pub) api for other workspaces
pub fn api_routes(definition: Arc<Mutex<ApiDefinition>>) -> Router {
    Router::state(definition).route(Method::GET, "/_sys/api", api).into()
}

/// `GET /_sys/action`, `/_sys/thread`, `/_sys/stats` and `/_sys/runtime`, see spec/action_inflight.md.
/// No access control, the http server serving it must bind loopback.
// lint: expect(unused_pub) api for other workspaces
pub fn routes() -> Router {
    Router::state(Arc::new(()))
        .route(Method::GET, "/_sys/action", action)
        .route(Method::GET, "/_sys/thread", thread)
        .route(Method::GET, "/_sys/stats", stats)
        .route(Method::GET, "/_sys/runtime", runtime)
        .into()
}
