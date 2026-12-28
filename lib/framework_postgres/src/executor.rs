use std::ops::DerefMut;

use framework::exception::Exception;

use crate::connection::Connection;

// run statements on `&Database` (one pooled connection per call) or `&mut Transaction` (pinned connection)
pub trait Executor {
    #[doc(hidden)]
    fn __conn(self) -> impl Future<Output = Result<impl DerefMut<Target = Connection> + Send, Exception>> + Send;
}
