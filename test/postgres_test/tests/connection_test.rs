#![cfg(test)]

use std::time::Duration;
use std::time::Instant;

use framework::exception::Exception;
use framework_macro::PostgresRow;
use framework_macro::e2e_test;
use framework_postgres::Database;
use framework_postgres::DbConfig;
use framework_postgres::database;
use framework_postgres::repository;
use tokio::time::sleep;
use tokio::time::timeout;

#[derive(PostgresRow, Debug, PartialEq)]
#[table(name = "connection_entity")]
struct ConnectionEntity {
    #[primary_key]
    #[column(name = "id")]
    id: i32,
    #[column(name = "name")]
    name: String,
}

// the same table with another type of id
#[derive(PostgresRow, Debug, PartialEq)]
#[table(name = "connection_entity")]
struct WideEntity {
    #[primary_key]
    #[column(name = "id")]
    id: i64,
    #[column(name = "name")]
    name: String,
}

// one connection, so every statement runs on the same one until it is discarded
fn client(password: &str, query_timeout: Duration) -> Database {
    Database::new(DbConfig {
        url: "postgres://postgres.test:5432/postgres".to_owned(),
        user: "postgres".to_owned(),
        password: password.to_owned(),
        client: env!("CARGO_PKG_NAME"),
        query_timeout,
        pool_max_size: 1,
        ..DbConfig::default()
    })
}

async fn process_id(db: &Database) -> Result<i32, Exception> {
    Ok(database::select_one(db, "SELECT pg_backend_pid()", &[]).await?.unwrap())
}

async fn statements(db: &Database) -> Result<i64, Exception> {
    Ok(database::select_one(db, "SELECT count(*) FROM pg_prepared_statements", &[]).await?.unwrap())
}

#[e2e_test]
async fn connection() -> Result<(), Exception> {
    let db = client("postgres", Duration::from_secs(1));
    database::execute(&db, "DROP TABLE IF EXISTS \"connection_entity\"", &[]).await?;
    database::execute(
        &db,
        "CREATE TABLE \"connection_entity\" (id INTEGER PRIMARY KEY, name VARCHAR(5) NOT NULL)",
        &[],
    )
    .await?;
    let entity = |id| ConnectionEntity { id, name: "name".to_owned() };

    // a statement is prepared once, raw sql is not
    let process = process_id(&db).await?;
    repository::insert(&db, &entity(1)).await?;
    repository::insert(&db, &entity(2)).await?;
    assert_eq!(statements(&db).await?, 1);

    // the connection is kept after a constraint violation
    repository::upsert(&db, &entity(1)).await?;
    let error = repository::insert(&db, &entity(1)).await.unwrap_err();
    let source = error.source.unwrap().message;
    assert!(source.contains("sqlstate=23505, detail=Key (id)=(1) already exists."), "source={source}");
    assert_eq!(process_id(&db).await?, process);

    // a statement that fails on its first use is still prepared
    let other = client("postgres", Duration::from_secs(1));
    repository::insert(&other, &entity(1)).await.unwrap_err();
    repository::insert(&other, &entity(1)).await.unwrap_err();
    repository::insert_ignore(&other, &entity(1)).await?;
    assert_eq!(statements(&other).await?, 2);

    // it is also kept in a transaction, which fails until rollback
    let mut tx = db.begin().await?;
    repository::insert(&mut tx, &entity(1)).await.unwrap_err();
    let error = repository::select_all::<ConnectionEntity>(&mut tx, vec![]).await.unwrap_err();
    assert_eq!(error.message, "transaction is aborted by a failed statement");
    tx.rollback().await?;
    assert_eq!(process_id(&db).await?, process);

    // both entities update by the same sql, the statement cached for an i32 id must not run with an i64 one
    let updates = vec![ConnectionEntity::NAME.update("a".to_owned())];
    assert_eq!(repository::update(&db, updates, vec![ConnectionEntity::ID.eq(1)]).await?, 1);
    let updates = vec![WideEntity::NAME.update("b".to_owned())];
    assert_eq!(repository::update(&db, updates, vec![WideEntity::ID.eq(1)]).await?, 1);
    assert_eq!(process_id(&db).await?, process);

    // a param that can't be sent does not reach the server
    database::execute(&db, "SELECT '\0'", &[]).await.unwrap_err();
    assert_eq!(process_id(&db).await?, process);

    // any other error discards the connection, here a cached statement whose table has changed
    assert_eq!(repository::select_all::<ConnectionEntity>(&db, vec![]).await?.len(), 2);
    database::execute(&db, "ALTER TABLE \"connection_entity\" ALTER COLUMN name TYPE TEXT", &[]).await?;
    database::execute(&db, "ALTER TABLE \"connection_entity\" ALTER COLUMN id TYPE BIGINT", &[]).await?;
    let error = repository::select_all::<WideEntity>(&db, vec![]).await.unwrap_err();
    let source = error.source.unwrap().message;
    assert!(source.contains("cached plan must not change result type"), "source={source}");
    assert_eq!(repository::select_all::<WideEntity>(&db, vec![]).await?.len(), 2);
    let process = process_id(&db).await?;

    // a query that times out is cancelled on the server
    let start = Instant::now();
    let error = database::execute(&db, "SELECT pg_sleep(30)", &[]).await.unwrap_err();
    assert!(error.message.starts_with("query timed out, url="), "message={}", error.message);
    assert!(start.elapsed() < Duration::from_secs(5));
    sleep(Duration::from_millis(500)).await;
    let running = "SELECT count(*) FROM pg_stat_activity WHERE pid = $1";
    assert_eq!(database::select_one::<i64>(&db, running, &[&process]).await?, Some(0));

    // a statement with an unsupported reply fails instead of waiting for it
    database::execute(&db, "COPY \"connection_entity\" TO STDOUT", &[]).await.unwrap_err();

    // a connection closed by the server while idle is not used
    let process = process_id(&db).await?;
    database::execute(&other, "SELECT pg_terminate_backend($1)", &[&process]).await?;
    sleep(Duration::from_millis(200)).await;
    assert_ne!(process_id(&db).await?, process);

    // one left in transaction by raw sql is not reused
    let process = process_id(&db).await?;
    database::execute(&db, "BEGIN", &[]).await?;
    assert_ne!(process_id(&db).await?, process);

    // a cancelled call leaves the reply on the connection, which is discarded
    let process = process_id(&db).await?;
    let slow = database::execute(&db, "SELECT pg_sleep(0.5)", &[]);
    timeout(Duration::from_millis(100), slow).await.unwrap_err();
    assert_ne!(process_id(&db).await?, process);

    let error = process_id(&client("wrong", Duration::from_secs(1))).await.unwrap_err();
    let trace = error.to_string();
    assert!(trace.contains("password authentication failed") && trace.contains("sqlstate=28P01"), "trace={trace}");

    Ok(())
}
