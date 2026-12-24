use std::sync::Arc;
use std::time::Duration;

use framework::console;
use framework::exception;
use framework::exception::Exception;
use framework::log;
use framework::metrics::Metrics;
use framework::pool::ResourceGuard;
use framework::pool::ResourcePool;
use framework::span;
use framework::stats;

use crate::connection::ConnectionManager;
use crate::error_code::VALKEY_ERROR;
use crate::resp::Value;

mod connection;
// lint: expect(unused_pub) prototype, api for other workspaces
#[cfg(target_os = "linux")]
pub mod pipelined;
mod resp;

pub mod error_code {
    use framework::exception::ErrorCode;

    // lint: expect(unused_pub) api for other workspaces
    pub const VALKEY_ERROR: ErrorCode = ErrorCode::new("VALKEY_ERROR");
}

// lint: expect(unused_pub) api for other workspaces
pub struct ValkeyConfig {
    pub url: String,
    pub user: String,
    pub password: String,
    pub client: &'static str, // pass as env!("CARGO_BIN_NAME") or env!("CARGO_PKG_NAME")
    pub timeout: Duration,
    pub pool_max_size: usize,
}

impl Default for ValkeyConfig {
    fn default() -> ValkeyConfig {
        ValkeyConfig {
            url: "valkey://localhost:6379".to_owned(),
            user: "default".to_owned(),
            password: String::new(),
            client: "",
            timeout: Duration::from_secs(5),
            pool_max_size: 50,
        }
    }
}

// lint: expect(unused_pub) api for other workspaces
pub struct Valkey {
    pool: Arc<ResourcePool<ConnectionManager>>,
    url: &'static str,
}

impl Valkey {
    // lint: expect(unused_pub) api for other workspaces
    pub fn new(config: ValkeyConfig) -> Valkey {
        console!("create valkey client, url={}, user={}", config.url, config.user);
        assert!(config.pool_max_size > 0, "pool_max_size must be positive");
        let address = config
            .url
            .strip_prefix("valkey://")
            .unwrap_or_else(|| panic!("valkey url must start with valkey://, url={}", config.url));
        let (host, port) = match address.rsplit_once(':') {
            Some((host, port)) => {
                (host, port.parse().unwrap_or_else(|err| panic!("failed to parse valkey url, error={err}")))
            }
            None => (address, 6379),
        };
        let host = host.to_owned();
        // url holds no credentials by convention, leaked once per pool to be referenced in errors
        let url: &'static str = config.url.leak();
        let pool = Arc::new(ResourcePool::new(
            ConnectionManager {
                host,
                port,
                user: config.user,
                password: config.password,
                client: config.client,
                timeout: config.timeout,
                url,
            },
            config.pool_max_size,
            Duration::from_mins(5),
            Duration::from_hours(1),
            Duration::from_secs(5),
        ));

        Valkey { pool, url }
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, Exception> {
        let _span = span!("valkey");
        let mut conn = self.checkout().await?;
        log!("get, key={key}");
        let value = conn.execute(&[b"GET", key.as_bytes()]).await?.into_string()?;
        stats!(valkey_read_keys = if value.is_some() { 1 } else { 0 });
        Ok(value)
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn set(&self, key: &str, value: &[u8], expiration: Option<Duration>) -> Result<(), Exception> {
        let _span = span!("valkey");
        let mut conn = self.checkout().await?;
        log!("set, key={key}, expiration={expiration:?}");
        let expiration = expiration.map(|expiration| expiration.as_millis().to_string());
        let mut command: Vec<&[u8]> = Vec::from([b"SET".as_slice(), key.as_bytes(), value]);
        if let Some(expiration) = &expiration {
            command.extend([b"PX", expiration.as_bytes()]);
        }
        conn.execute(&command).await?;
        stats!(valkey_write_keys = 1);
        Ok(())
    }

    // return true if set
    // lint: expect(unused_pub) api for other workspaces
    pub async fn set_if_absent(
        &self,
        key: &str,
        value: &[u8],
        expiration: Option<Duration>,
    ) -> Result<bool, Exception> {
        let _span = span!("valkey");
        let mut conn = self.checkout().await?;
        log!("set_if_absent, key={key}, expiration={expiration:?}");
        let expiration = expiration.map(|expiration| expiration.as_millis().to_string());
        let mut command: Vec<&[u8]> = Vec::from([b"SET".as_slice(), key.as_bytes(), value, b"NX"]);
        if let Some(expiration) = &expiration {
            command.extend([b"PX", expiration.as_bytes()]);
        }
        // replies OK, or null if the key exists
        let set = conn.execute(&command).await? != Value::Null;
        stats!(valkey_write_keys = if set { 1 } else { 0 });
        Ok(set)
    }

    // return true if deleted
    // lint: expect(unused_pub) api for other workspaces
    pub async fn delete(&self, key: &str) -> Result<bool, Exception> {
        let _span = span!("valkey");
        let mut conn = self.checkout().await?;
        log!("delete, key={key}");
        let deleted = conn.execute(&[b"DEL", key.as_bytes()]).await?.into_integer()?;
        stats!(valkey_write_keys = deleted);
        Ok(deleted != 0)
    }

    // return the value after the increment, a missing key counts from 0
    // lint: expect(unused_pub) api for other workspaces
    pub async fn increase(&self, key: &str, increment: i64) -> Result<i64, Exception> {
        let _span = span!("valkey");
        let mut conn = self.checkout().await?;
        log!("increase, key={key}, increment={increment}");
        let value =
            conn.execute(&[b"INCRBY", key.as_bytes(), increment.to_string().as_bytes()]).await?.into_integer()?;
        stats!(valkey_write_keys = 1);
        Ok(value)
    }

    async fn checkout(&self) -> Result<ResourceGuard<'_, ConnectionManager>, Exception> {
        self.pool.checkout().await.map_err(|err| {
            exception!(code = VALKEY_ERROR, source = err, "failed to get valkey connection, url={}", self.url)
        })
    }

    // lint: expect(unused_pub) api for other workspaces
    pub fn metrics(&self) -> impl Fn(&mut Metrics) + Send + 'static {
        let pool = Arc::clone(&self.pool);
        move |metrics| metrics.add_stat("active_valkey_conns", pool.active_count() as u64)
    }
}
