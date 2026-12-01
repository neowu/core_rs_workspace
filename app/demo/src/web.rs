use std::hint;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use framework::asset_path;
use framework::exception::Exception;
use framework::http::Method;
use framework::http::StatusCode;
use framework::log;
use framework::log::trace;
use framework::task::block_in_place;
use framework::web::request::Request;
use framework::web::response::Response;
use framework::web::router::Router;
use tokio::time::sleep;

pub(crate) fn routes() -> Router {
    Router::new().file("/", asset_path!("assets/web/index.html")).dir("/static/", asset_path!("assets/web/")).merge(
        Router::state(Arc::new(())).route(Method::GET, "/503", http_503).route(Method::GET, "/long", long).route(
            Method::GET,
            "/spin",
            spin,
        ),
    )
}

async fn http_503(_state: Arc<()>, _request: Request) -> Result<Response, Exception> {
    trace();
    Ok(Response::empty().status(StatusCode::SERVICE_UNAVAILABLE))
}

async fn long(_state: Arc<()>, _request: Request) -> Result<Response, Exception> {
    sleep(Duration::from_secs(20)).await;
    Ok(Response::empty().status(StatusCode::OK))
}

async fn spin(_state: Arc<()>, _request: Request) -> Result<Response, Exception> {
    let spin = || {
        log!("start block");
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(3) {
            hint::spin_loop();
        }
        trace();
    };
    block_in_place(spin);
    Ok(Response::empty().status(StatusCode::OK))
}
