use std::sync::Arc;

use framework::exception::Exception;
use framework::web::router::Router;
use framework_macro::api;

#[api]
trait OperationService {
    #[get]
    #[path("/_sys/operation/ping")]
    async fn ping(&self) -> Result<(), Exception>;
}

struct OperationServiceImpl;

impl OperationService for OperationServiceImpl {
    async fn ping(&self) -> Result<(), Exception> {
        Ok(())
    }
}

pub(crate) fn routes() -> Router {
    let service = OperationServiceImpl;
    OperationService::route(Arc::new(service)).into()
}
