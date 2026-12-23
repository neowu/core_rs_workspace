use framework::exception;
use framework::exception::Exception;
use framework::log;
use framework::span;
use framework::stats;

use crate::error_code::DB_ERROR;
use crate::executor::Executor;
use crate::executor::FromRow;
use crate::executor::QueryParam;

pub async fn execute(database: impl Executor, statement: &str, params: &[&QueryParam]) -> Result<u64, Exception> {
    let _span = span!("db");
    let conn = database.__conn().await?;
    log!("execute, sql={statement}, params={params:?}");
    let rows = conn.with_timeout(conn.client.execute(statement, params)).await?;
    stats!(db_write_rows = rows);
    Ok(rows)
}

// lint: expect(unused_pub) api for other workspaces
pub async fn select_one<T>(
    database: impl Executor,
    statement: &str,
    params: &[&QueryParam],
) -> Result<Option<T>, Exception>
where
    T: FromRow,
{
    let _span = span!("db");
    let conn = database.__conn().await?;
    log!("select_one, sql={statement}, params={params:?}");
    let row = conn.with_timeout(conn.client.query_opt(statement, params)).await?;
    stats!(db_read_rows = if row.is_some() { 1 } else { 0 });
    row.map(T::try_from).transpose().map_err(|err| exception!(code = DB_ERROR, source = err, "failed to map row"))
}

// lint: expect(unused_pub) api for other workspaces
pub async fn select<T>(database: impl Executor, statement: &str, params: &[&QueryParam]) -> Result<Vec<T>, Exception>
where
    T: FromRow,
{
    let _span = span!("db");
    let conn = database.__conn().await?;
    log!("select, sql={statement}, params={params:?}");
    let rows = conn.with_timeout(conn.client.query(statement, params)).await?;
    stats!(db_read_rows = rows.len());
    rows.into_iter()
        .map(T::try_from)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| exception!(code = DB_ERROR, source = err, "failed to map row"))
}
