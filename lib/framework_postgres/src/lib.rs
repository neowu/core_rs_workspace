use std::ops::DerefMut;
use std::sync::Arc;
use std::time::Duration;

use framework::console;
use framework::exception;
use framework::exception::Exception;
use framework::metrics::Metrics;
use framework::pool::ResourceGuard;
use framework::pool::ResourcePool;

use crate::connection::ConnectionManager;
use crate::connection::Login;
use crate::error_code::DB_ERROR;

mod column;
mod connection;
pub mod database;
mod executor;
mod field;
mod message;
pub mod repository;
mod row;
mod transaction;

pub use column::Json;
pub use column::QueryParam;
pub use column::ReadColumn;
pub use column::WriteColumn;
pub use executor::Executor;
pub use field::Cond;
pub use field::Field;
pub use field::Update;
pub use row::FieldType;
pub use row::InsertAutoIncrementRow;
pub use row::InsertRow;
pub use row::RowType;
pub use row::RowValues;
pub use row::SelectRow;
pub use row::TableRow;
pub use transaction::Transaction;

#[doc(hidden)]
pub use crate::connection::Connection;

pub mod error_code {
    use framework::exception::ErrorCode;

    // lint: expect(unused_pub) api for other workspaces
    pub const DB_ERROR: ErrorCode = ErrorCode::new("DB_ERROR");
}

impl Executor for &Database {
    async fn __conn(self) -> Result<impl DerefMut<Target = Connection> + Send, Exception> {
        self.checkout().await
    }
}

pub struct Database {
    pool: Arc<ResourcePool<ConnectionManager>>,
    url: &'static str,
}

pub struct DbConfig {
    pub url: String,
    pub user: String,
    pub password: String,
    pub client: &'static str, // pass as env!("CARGO_BIN_NAME") or env!("CARGO_PKG_NAME")
    pub query_timeout: Duration,
    // covers connect and its retries
    pub checkout_timeout: Duration,
    pub pool_max_size: usize,
}

impl Default for DbConfig {
    fn default() -> DbConfig {
        DbConfig {
            url: "postgres://localhost:5432/postgres".to_owned(),
            user: "postgres".to_owned(),
            password: String::new(),
            client: "",
            query_timeout: Duration::from_secs(5),
            checkout_timeout: Duration::from_secs(5),
            pool_max_size: 50,
        }
    }
}

impl Database {
    pub fn new(config: DbConfig) -> Database {
        console!("create database client, url={}, user={}", config.url, config.user);
        assert!(config.pool_max_size > 0, "pool_max_size must be positive");
        let (host, port, database) =
            parse_url(&config.url).unwrap_or_else(|| panic!("invalid postgres url, url={}", config.url));
        let login = Login { user: config.user, password: config.password, database, client: config.client };
        // url holds no credentials by convention, leaked once per pool to be referenced in errors
        let url: &'static str = config.url.leak();
        let pool = Arc::new(ResourcePool::new(
            ConnectionManager { host, port, login, query_timeout: config.query_timeout, url },
            config.pool_max_size,
            Duration::from_mins(5),
            Duration::from_hours(1),
            config.checkout_timeout,
        ));

        Database { pool, url }
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn begin(&self) -> Result<Transaction<'_>, Exception> {
        Transaction::begin(self.checkout().await?).await
    }

    async fn checkout(&self) -> Result<ResourceGuard<'_, ConnectionManager>, Exception> {
        self.pool
            .checkout()
            .await
            .map_err(|err| exception!(code = DB_ERROR, source = err, "failed to get db connection, url={}", self.url))
    }

    pub fn metrics(&self) -> impl Fn(&mut Metrics) + Send + 'static {
        let pool = Arc::clone(&self.pool);
        move |metrics| metrics.add_stat("active_db_conns", pool.active_count() as u64)
    }
}

// TODO: enforce only one format of url needed
// postgres://host[:port][/database], user info and params are not supported
fn parse_url(url: &str) -> Option<(String, u16, Option<String>)> {
    let address = url.strip_prefix("postgres://").or_else(|| url.strip_prefix("postgresql://"))?;
    if address.contains(['@', '?']) {
        return None;
    }
    let (address, database) = address.split_once('/').unwrap_or((address, ""));
    let (host, port) = match address.rsplit_once(':') {
        Some((host, port)) => (host, port.parse().ok()?),
        None => (address, 5432),
    };
    if host.is_empty() {
        return None;
    }
    Some((host.to_owned(), port, (!database.is_empty()).then(|| database.to_owned())))
}

#[cfg(test)]
mod tests {
    use super::parse_url;

    #[test]
    fn url() {
        let database = Some("db".to_owned());
        assert_eq!(parse_url("postgres://host:1234/db"), Some(("host".to_owned(), 1234, database.clone())));
        assert_eq!(parse_url("postgresql://10.0.0.1/db"), Some(("10.0.0.1".to_owned(), 5432, database)));
        assert_eq!(parse_url("postgres://host"), Some(("host".to_owned(), 5432, None)));
        assert_eq!(parse_url("postgres://user:password@host/db"), None);
        assert_eq!(parse_url("postgres://host/db?sslmode=require"), None);
        assert_eq!(parse_url("postgres://host:port/db"), None);
        assert_eq!(parse_url("host:5432"), None);
    }
}
