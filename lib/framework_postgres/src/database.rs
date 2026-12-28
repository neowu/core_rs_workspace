use framework::exception::Exception;
use framework::log;
use framework::span;
use framework::stats;

use crate::column::QueryParam;
use crate::connection::Prepare;
use crate::executor::Executor;
use crate::repository::single_row;
use crate::row::SelectRow;

pub async fn execute(database: impl Executor, sql: &str, params: &[&dyn QueryParam]) -> Result<u64, Exception> {
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    log!("execute, sql={sql}, params={params:?}");
    let rows = conn.execute(sql, params, Prepare::Once).await?;
    stats!(db_write_rows = rows);
    Ok(rows)
}

// lint: expect(unused_pub) api for other workspaces
pub async fn select_one<T>(
    database: impl Executor,
    sql: &str,
    params: &[&dyn QueryParam],
) -> Result<Option<T>, Exception>
where
    T: SelectRow + Send,
{
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    log!("select_one, sql={sql}, params={params:?}");
    let rows = conn.select(sql, params, Prepare::Once, 2).await?;
    single_row(rows)
}

// lint: expect(unused_pub) api for other workspaces
pub async fn select_all<T>(database: impl Executor, sql: &str, params: &[&dyn QueryParam]) -> Result<Vec<T>, Exception>
where
    T: SelectRow + Send,
{
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    log!("select_all, sql={sql}, params={params:?}");
    let rows = conn.select(sql, params, Prepare::Once, usize::MAX).await?;
    stats!(db_read_rows = rows.len());
    Ok(rows)
}
