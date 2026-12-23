use framework::exception;
use framework::exception::Exception;
use framework::log;
use framework::span;
use framework::stats;

use crate::entity::Entity;
use crate::entity::Insert;
use crate::entity::InsertWithAutoIncrementId;
use crate::error_code::DB_ERROR;
use crate::executor::Executor;
use crate::executor::FromRow;
use crate::executor::QueryParam;
use crate::field::Cond;
use crate::field::Update;
use crate::field::build_conditions;
use crate::field::build_update;

pub async fn insert<T: Insert>(database: impl Executor, entity: &T) -> Result<(), Exception> {
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let sql = T::__insert_sql();
    let params = entity.__insert_params();
    log!("insert, sql={sql}, params={params:?}");
    let statement = conn.prepared_statement(sql).await?;
    let rows = conn.with_timeout(conn.client.execute(&statement, &params)).await?;
    stats!(db_write_rows = rows);
    Ok(())
}

// return true if inserted
pub async fn insert_ignore<T: Insert>(database: impl Executor, entity: &T) -> Result<bool, Exception> {
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let sql = T::__insert_ignore_sql();
    let params = entity.__insert_params();
    log!("insert_ignore, sql={sql}, params={params:?}");
    let statement = conn.prepared_statement(sql).await?;
    let rows = conn.with_timeout(conn.client.execute(&statement, &params)).await?;
    stats!(db_write_rows = rows);
    Ok(rows != 0)
}

// return true if inserted
// lint: expect(unused_pub) api for other workspaces
pub async fn upsert<T: Insert>(database: impl Executor, entity: &T) -> Result<bool, Exception> {
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let sql = T::__upsert_sql();
    let params = entity.__insert_params();
    log!("upsert, sql={sql}, params={params:?}");
    let statement = conn.prepared_statement(sql).await?;
    let row = conn.with_timeout(conn.client.query_one(&statement, &params)).await?;
    let inserted: bool =
        row.try_get(0).map_err(|err| exception!(code = DB_ERROR, source = err, "failed to get result"))?;
    log!("inserted={inserted}");
    stats!(db_write_rows = 1); // postgres upsert always affects row
    Ok(inserted)
}

// lint: expect(unused_pub) api for other workspaces
pub async fn insert_with_auto_increment_id<T: InsertWithAutoIncrementId>(
    database: impl Executor,
    entity: &T,
) -> Result<i64, Exception> {
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let sql = T::__insert_sql();
    let params = entity.__insert_params();
    log!("insert, sql={sql}, params={params:?}");
    let statement = conn.prepared_statement(sql).await?;
    let row = conn.with_timeout(conn.client.query_one(&statement, &params)).await?;
    let id: i64 = row.try_get(0).map_err(|err| exception!(code = DB_ERROR, source = err, "failed to get result"))?;
    stats!(db_write_rows = 1);
    Ok(id)
}

pub async fn select_one<T>(database: impl Executor, conditions: Vec<Cond<T>>) -> Result<Option<T>, Exception>
where
    T: Entity + FromRow,
{
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let mut sql = T::__select_sql().to_owned();
    let mut params: Vec<&QueryParam> = vec![];
    build_conditions(&conditions, &mut sql, &mut params);
    log!("select_one, sql={sql}, params={params:?}");
    let statement = conn.prepared_statement(&sql).await?;
    let row = conn.with_timeout(conn.client.query_opt(&statement, &params)).await?;
    stats!(db_read_rows = if row.is_some() { 1 } else { 0 });
    row.map(T::try_from).transpose().map_err(|err| exception!(code = DB_ERROR, source = err, "failed to map row"))
}

// lint: expect(unused_pub) api for other workspaces
pub async fn select_all<T>(database: impl Executor, conditions: Vec<Cond<T>>) -> Result<Vec<T>, Exception>
where
    T: Entity + FromRow,
{
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let mut sql = T::__select_sql().to_owned();
    let mut params: Vec<&QueryParam> = vec![];
    build_conditions(&conditions, &mut sql, &mut params);
    log!("select, sql={sql}, params={params:?}");
    let statement = conn.prepared_statement(&sql).await?;
    let rows = conn.with_timeout(conn.client.query(&statement, &params)).await?;
    stats!(db_read_rows = rows.len());
    rows.into_iter()
        .map(T::try_from)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| exception!(code = DB_ERROR, source = err, "failed to map row"))
}

pub async fn update<T: Entity>(
    database: impl Executor,
    updates: Vec<Update<T>>,
    conditions: Vec<Cond<T>>,
) -> Result<u64, Exception> {
    let _span = span!("db");
    if updates.is_empty() {
        return Err(exception!("updates must not be empty"));
    }
    let mut conn = database.__conn().await?;
    let mut sql = format!("UPDATE \"{}\"", T::__table_name());
    let mut params: Vec<&QueryParam> = vec![];
    build_update(&updates, &mut sql, &mut params);
    build_conditions(&conditions, &mut sql, &mut params);
    log!("update, sql={sql}, params={params:?}");
    let statement = conn.prepared_statement(&sql).await?;
    let rows = conn.with_timeout(conn.client.execute(&statement, &params)).await?;
    stats!(db_write_rows = rows);
    Ok(rows)
}

// lint: expect(unused_pub) api for other workspaces
pub async fn delete<T: Entity>(database: impl Executor, conditions: Vec<Cond<T>>) -> Result<u64, Exception> {
    let _span = span!("db");
    let mut conn = database.__conn().await?;
    let mut sql = format!("DELETE FROM \"{}\"", T::__table_name());
    let mut params: Vec<&QueryParam> = vec![];
    build_conditions(&conditions, &mut sql, &mut params);
    log!("delete, sql={sql}, params={params:?}");
    let statement = conn.prepared_statement(&sql).await?;
    let rows = conn.with_timeout(conn.client.execute(&statement, &params)).await?;
    stats!(db_write_rows = rows);
    Ok(rows)
}
