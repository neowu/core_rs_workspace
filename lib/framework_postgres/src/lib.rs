use std::ops::DerefMut;
use std::str::FromStr as _;
use std::sync::Arc;
use std::time::Duration;

use framework::console;
use framework::exception;
use framework::exception::Exception;
use framework::metrics::Metrics;
use framework::pool::ResourceGuard;
use framework::pool::ResourcePool;

use crate::connection::ConnectionManager;
use crate::error_code::DB_ERROR;

mod connection;
pub mod database;
mod entity;
mod executor;
mod field;
pub mod repository;
mod transaction;
pub mod types;

pub use executor::Executor;
pub use executor::FromRow;
pub use executor::QueryParam;
pub use field::Cond;
pub use field::Field;
pub use field::Update;
pub use tokio_postgres::Config;
pub use tokio_postgres::Error as PgError;
pub use tokio_postgres::Row;
pub use tokio_postgres::types::Json;
pub use tokio_postgres::types::ToSql;
pub use transaction::Transaction;

#[doc(hidden)]
pub use crate::connection::Connection;
#[doc(hidden)]
pub use crate::entity::Entity;
#[doc(hidden)]
pub use crate::entity::Insert;
#[doc(hidden)]
pub use crate::entity::InsertWithAutoIncrementId;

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
            pool_max_size: 50,
        }
    }
}

impl Database {
    pub fn new(config: DbConfig) -> Database {
        console!("create database client, url={}, user={}", config.url, config.user);
        assert!(config.pool_max_size > 0, "pool_max_size must be positive");
        let mut postgres_config =
            Config::from_str(&config.url).unwrap_or_else(|err| panic!("failed to parse postgres url, error={err}"));
        postgres_config.user(config.user);
        postgres_config.password(config.password);
        postgres_config.connect_timeout(Duration::from_secs(5));
        // keeps idle connections tracked by the network, a silent peer closes the socket in about 30s
        postgres_config.keepalives_idle(Duration::from_secs(25));
        postgres_config.keepalives_interval(Duration::from_secs(2));
        postgres_config.keepalives_retries(3);
        // keepalive does not probe while sent data is unacked, this bounds a statement written to a dead peer
        postgres_config.tcp_user_timeout(Duration::from_secs(30));
        if !config.client.is_empty() {
            postgres_config.application_name(config.client);
        }
        // url holds no credentials by convention, leaked once per pool to be referenced in errors
        let url: &'static str = config.url.leak();
        let pool = Arc::new(ResourcePool::new(
            ConnectionManager { config: postgres_config, query_timeout: config.query_timeout, url },
            config.pool_max_size,
            Duration::from_mins(5),
            Duration::from_hours(1),
            Duration::from_secs(5),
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
