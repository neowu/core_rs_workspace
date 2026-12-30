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
use crate::string::ValkeyString;

// lint: expect(unused_pub) api for other workspaces
pub struct ValkeyConfig {
    pub url: String,
    pub client: &'static str, // pass as env!("CARGO_BIN_NAME") or env!("CARGO_PKG_NAME")
    pub timeout: Duration,
    // covers connect and its retries, set it short for a cache, which falls back to its loader
    pub checkout_timeout: Duration,
    pub pool_max_size: usize,
}

impl Default for ValkeyConfig {
    fn default() -> ValkeyConfig {
        ValkeyConfig {
            url: "valkey://localhost:6379".to_owned(),
            client: "",
            timeout: Duration::from_secs(5),
            checkout_timeout: Duration::from_secs(5),
            pool_max_size: 50,
        }
    }
}

pub struct Valkey {
    pool: Arc<ResourcePool<ConnectionManager>>,
    url: &'static str,
}

impl Valkey {
    // lint: expect(unused_pub) api for other workspaces
    pub fn new(config: ValkeyConfig) -> Valkey {
        console!("create valkey client, url={}", config.url);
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
            ConnectionManager { host, port, client: config.client, timeout: config.timeout, url },
            config.pool_max_size,
            Duration::from_mins(5),
            Duration::from_hours(1),
            config.checkout_timeout,
        ));

        Valkey { pool, url }
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn get(&self, key: &str) -> Result<Option<ValkeyString>, Exception> {
        let _span = span!("valkey");
        let mut conn = self.checkout().await?;
        log!("get, key={key}");
        let value = conn.execute(&["GET", key]).await?.into_string()?;
        stats!(valkey_read_keys = if value.is_some() { 1 } else { 0 });
        Ok(value)
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn set(&self, key: &str, value: &str, expiration: Option<Duration>) -> Result<(), Exception> {
        let _span = span!("valkey");
        let mut conn = self.checkout().await?;
        log!("set, key={key}, expiration={expiration:?}");
        let expiration = expiration.map(|expiration| expiration.as_millis().to_string());
        let mut command = Vec::from(["SET", key, value]);
        if let Some(expiration) = &expiration {
            command.extend(["PX", expiration.as_str()]);
        }
        conn.execute(&command).await?;
        stats!(valkey_write_keys = 1);
        Ok(())
    }

    // return true if set
    // lint: expect(unused_pub) api for other workspaces
    pub async fn set_if_absent(&self, key: &str, value: &str, expiration: Option<Duration>) -> Result<bool, Exception> {
        let _span = span!("valkey");
        let mut conn = self.checkout().await?;
        log!("set_if_absent, key={key}, expiration={expiration:?}");
        let expiration = expiration.map(|expiration| expiration.as_millis().to_string());
        let mut command = Vec::from(["SET", key, value, "NX"]);
        if let Some(expiration) = &expiration {
            command.extend(["PX", expiration.as_str()]);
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
        let deleted = conn.execute(&["DEL", key]).await?.into_integer()?;
        stats!(valkey_write_keys = deleted);
        Ok(deleted != 0)
    }

    // return the value after the increment, a missing key counts from 0
    // lint: expect(unused_pub) api for other workspaces
    pub async fn increase(&self, key: &str, increment: i64) -> Result<i64, Exception> {
        let _span = span!("valkey");
        let mut conn = self.checkout().await?;
        log!("increase, key={key}, increment={increment}");
        let value = conn.execute(&["INCRBY", key, &increment.to_string()]).await?.into_integer()?;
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::AsyncReadExt as _;
    use tokio::io::AsyncWriteExt as _;
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::Valkey;
    use super::ValkeyConfig;

    #[tokio::test]
    async fn rejected_login_is_not_retried() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("valkey://{}", listener.local_addr().unwrap());
        let valkey = Valkey::new(ValkeyConfig { url, ..ValkeyConfig::default() });

        let server = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _size = stream.read(&mut [0; 1024]).await.unwrap();
            stream.write_all(b"-NOAUTH HELLO must be called with the client already authenticated\r\n").await.unwrap();
        };
        let (result, ()) = tokio::join!(timeout(Duration::from_millis(900), valkey.get("key")), server);

        let error = result.unwrap().unwrap_err();
        assert!(error.source.unwrap().message.contains("NOAUTH"));
    }

    #[tokio::test]
    async fn checkout_waits_until_server_loaded() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("valkey://{}", listener.local_addr().unwrap());
        let valkey = Valkey::new(ValkeyConfig { url, ..ValkeyConfig::default() });

        let server = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let replies = [
                ("HELLO", "+OK\r\n"),
                ("PING", "-LOADING Valkey is loading the dataset in memory\r\n"),
                ("PING", "+PONG\r\n"),
                ("GET", "$5\r\nvalue\r\n"),
            ];
            for (command, reply) in replies {
                let mut buf = [0; 1024];
                let size = stream.read(&mut buf).await.unwrap();
                let request = str::from_utf8(&buf[..size]).unwrap();
                assert!(request.contains(command), "command={command}, request={request}");
                stream.write_all(reply.as_bytes()).await.unwrap();
            }
        };
        let (value, ()) =
            timeout(Duration::from_secs(5), async { tokio::join!(valkey.get("key"), server) }).await.unwrap();

        assert_eq!(value.unwrap().as_deref(), Some("value"));
    }

    #[tokio::test]
    async fn connect_is_bounded_by_checkout_timeout() {
        // nothing listens on port 1
        let valkey = Valkey::new(ValkeyConfig {
            url: "valkey://127.0.0.1:1".to_owned(),
            checkout_timeout: Duration::from_millis(50),
            ..ValkeyConfig::default()
        });
        let error = timeout(Duration::from_millis(900), valkey.get("key")).await.unwrap().unwrap_err();
        assert_eq!(error.source.unwrap().message, "timeout");
    }
}
