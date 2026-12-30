use std::time::Duration;

use framework::exception::Exception;
use framework_macro::e2e_test;
use framework_postgres::Database;
use framework_postgres::DbConfig;
use framework_postgres::database;
use framework_postgres::error_code;

#[e2e_test]
async fn error() -> Result<(), Exception> {
    // nothing listens on port 1, connect is retried until the checkout timeout
    let db = Database::new(DbConfig {
        url: "postgres://postgres.test:1/missing_db".to_owned(),
        user: "postgres".to_owned(),
        password: "postgres".to_owned(),
        client: env!("CARGO_PKG_NAME"),
        checkout_timeout: Duration::from_millis(100),
        pool_max_size: 1,
        ..DbConfig::default()
    });

    let error = database::execute(&db, "SELECT 1", &[]).await.unwrap_err();
    assert_eq!(error.code, Some(error_code::DB_ERROR));
    assert_eq!(error.message, "failed to get db connection, url=postgres://postgres.test:1/missing_db");

    let db = postgres_test::client();
    let error = database::execute(&db, "SELECT * FROM missing_table", &[]).await.unwrap_err();
    assert_eq!(error.code, Some(error_code::DB_ERROR));
    assert_eq!(error.message, "failed to call db, url=postgres://postgres.test:5432/postgres");

    Ok(())
}
