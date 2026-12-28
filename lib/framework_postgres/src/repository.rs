use framework::exception;
use framework::exception::Exception;
use framework::log;
use framework::span;
use framework::stats;

use crate::column::QueryParam;
use crate::connection::Prepare;
use crate::error_code::DB_ERROR;
use crate::executor::Executor;
use crate::field::Cond;
use crate::field::Update;
use crate::field::build_conditions;
use crate::field::build_update;
use crate::row::InsertAutoIncrementRow;
use crate::row::InsertRow;
use crate::row::SelectRow;
use crate::row::TableRow;

pub async fn insert<T: InsertRow>(database: impl Executor, row: &T) -> Result<(), Exception> {
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let sql = T::INSERT_SQL;
    let params = row.insert_params();
    log!("insert, sql={sql}, params={params:?}");
    let rows = conn.execute(sql, &params, Prepare::Cached).await?;
    stats!(db_write_rows = rows);
    Ok(())
}

// return true if inserted
pub async fn insert_ignore<T: InsertRow>(database: impl Executor, row: &T) -> Result<bool, Exception> {
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let sql = T::INSERT_IGNORE_SQL;
    let params = row.insert_params();
    log!("insert_ignore, sql={sql}, params={params:?}");
    let rows = conn.execute(sql, &params, Prepare::Cached).await?;
    stats!(db_write_rows = rows);
    Ok(rows != 0)
}

// return true if inserted
// lint: expect(unused_pub) api for other workspaces
pub async fn upsert<T: InsertRow>(database: impl Executor, row: &T) -> Result<bool, Exception> {
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let sql = T::UPSERT_SQL;
    let params = row.insert_params();
    log!("upsert, sql={sql}, params={params:?}");
    let inserted: bool = returned_value(conn.select(sql, &params, Prepare::Cached, 1).await?)?;
    log!("inserted={inserted}");
    stats!(db_write_rows = 1); // postgres upsert always affects row
    Ok(inserted)
}

// lint: expect(unused_pub) api for other workspaces
pub async fn insert_with_auto_increment_id<T: InsertAutoIncrementRow>(
    database: impl Executor,
    row: &T,
) -> Result<i64, Exception> {
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let sql = T::INSERT_SQL;
    let params = row.insert_params();
    log!("insert, sql={sql}, params={params:?}");
    let id: i64 = returned_value(conn.select(sql, &params, Prepare::Cached, 1).await?)?;
    stats!(db_write_rows = 1);
    Ok(id)
}

pub async fn select_one<T>(database: impl Executor, conditions: Vec<Cond<T>>) -> Result<Option<T>, Exception>
where
    T: TableRow + SelectRow + Send,
{
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let mut sql = T::SELECT_SQL.to_owned();
    let mut params: Vec<&dyn QueryParam> = vec![];
    build_conditions(&conditions, &mut sql, &mut params);
    log!("select_one, sql={sql}, params={params:?}");
    let rows = conn.select(&sql, &params, Prepare::Cached, 2).await?;
    single_row(rows)
}

// lint: expect(unused_pub) api for other workspaces
pub async fn select_all<T>(database: impl Executor, conditions: Vec<Cond<T>>) -> Result<Vec<T>, Exception>
where
    T: TableRow + SelectRow + Send,
{
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let mut sql = T::SELECT_SQL.to_owned();
    let mut params: Vec<&dyn QueryParam> = vec![];
    build_conditions(&conditions, &mut sql, &mut params);
    log!("select_all, sql={sql}, params={params:?}");
    let rows = conn.select(&sql, &params, Prepare::Cached, usize::MAX).await?;
    stats!(db_read_rows = rows.len());
    Ok(rows)
}

pub async fn update<T: TableRow>(
    database: impl Executor,
    updates: Vec<Update<T>>,
    conditions: Vec<Cond<T>>,
) -> Result<u64, Exception> {
    let _span = span!("db");
    if updates.is_empty() {
        return Err(exception!("updates must not be empty"));
    }
    let mut conn = database.__conn().await?;
    let mut sql = format!("UPDATE \"{}\"", T::TABLE);
    let mut params: Vec<&dyn QueryParam> = vec![];
    build_update(&updates, &mut sql, &mut params);
    build_conditions(&conditions, &mut sql, &mut params);
    log!("update, sql={sql}, params={params:?}");
    let rows = conn.execute(&sql, &params, Prepare::Cached).await?;
    stats!(db_write_rows = rows);
    Ok(rows)
}

// lint: expect(unused_pub) api for other workspaces
pub async fn delete<T: TableRow>(database: impl Executor, conditions: Vec<Cond<T>>) -> Result<u64, Exception> {
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let mut sql = format!("DELETE FROM \"{}\"", T::TABLE);
    let mut params: Vec<&dyn QueryParam> = vec![];
    build_conditions(&conditions, &mut sql, &mut params);
    log!("delete, sql={sql}, params={params:?}");
    let rows = conn.execute(&sql, &params, Prepare::Cached).await?;
    stats!(db_write_rows = rows);
    Ok(rows)
}

// which row comes first would be arbitrary, to take one of many order them and use LIMIT 1
pub(crate) fn single_row<T>(mut rows: Vec<T>) -> Result<Option<T>, Exception> {
    stats!(db_read_rows = rows.len());
    if rows.len() > 1 {
        return Err(exception!(code = DB_ERROR, "failed to select one, error=MORE_THAN_ONE_ROW"));
    }
    Ok(rows.pop())
}

fn returned_value<T>(mut rows: Vec<T>) -> Result<T, Exception> {
    rows.pop().ok_or_else(|| exception!(code = DB_ERROR, "insert returned no row"))
}
