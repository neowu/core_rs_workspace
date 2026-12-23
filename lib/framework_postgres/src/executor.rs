use std::ops::DerefMut;

use framework::exception::Exception;
use tokio_postgres::Error as PgError;
use tokio_postgres::Row;
use tokio_postgres::types::FromSqlOwned;
use tokio_postgres::types::ToSql;

use crate::connection::Connection;

// run statements on `&Database` (one pooled connection per call) or `&mut Transaction` (pinned connection)
pub trait Executor {
    #[doc(hidden)]
    fn __conn(self) -> impl Future<Output = Result<impl DerefMut<Target = Connection> + Send, Exception>> + Send;
}

// a borrowed query param, shaped exactly as tokio_postgres takes them: `&[&(dyn ToSql + Sync)]`.
// `Send` cannot be added here, a `Vec<&(dyn ToSql + Sync + Send)>` does not coerce to that slice.
pub type QueryParam = dyn ToSql + Sync;

pub trait FromRow: Sized {
    fn try_from(row: Row) -> Result<Self, PgError>;
}

impl<T> FromRow for T
where
    T: FromSqlOwned,
{
    fn try_from(row: Row) -> Result<T, PgError> {
        row.try_get(0)
    }
}
