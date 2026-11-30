use std::sync::Arc;

use bytes::Bytes;
use http::Method;

use crate::exception::Exception;
use crate::http::TEXT_PLAIN;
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

/// `GET /_sys/action` lists the actions in flight with the trace each has written so far,
/// `GET /_sys/thread` dumps the stack of every thread,
/// `GET /_sys/stats` shows the stats of the latest metrics record,
/// `GET /_sys/runtime` reads cpu, memory, network and runtime usage as of the request. No access control, the http server serving it must bind loopback.
pub fn routes() -> Router {
    Router::state(Arc::new(()))
        .route(Method::GET, "/_sys/action", action)
        .route(Method::GET, "/_sys/thread", thread)
        .route(Method::GET, "/_sys/stats", stats)
        .route(Method::GET, "/_sys/runtime", runtime)
        .into()
}
