use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use framework::exception;
use framework::exception::Exception;
use framework::system;
use framework::tcp;
use tokio::time::timeout;

use crate::connection::Connection;
use crate::connection::check_size;
use crate::error_code::NATS_ERROR;
use crate::protocol::Message;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// The servers of one cluster, any of them serves every subject and stream. Share one per app. It holds no connection:
/// each task that uses nats has a `Link` of its own.
#[derive(Clone)]
pub struct Client {
    servers: Arc<Servers>,
}

struct Servers {
    addresses: Vec<(String, u16)>,
    // connections are spread over the servers
    next: AtomicUsize,
    // as the last connection tells, none before the first
    max_payload: AtomicUsize,
    url: String,
}

impl Client {
    /// The url lists servers, e.g. `nats://nats-0:4222,nats://nats-1:4222`. Nothing connects until it is needed, an app
    /// starts without nats.
    pub fn new(url: &str) -> Client {
        Client {
            servers: Arc::new(Servers {
                addresses: url.split(',').map(parse_address).collect(),
                next: AtomicUsize::new(0),
                max_payload: AtomicUsize::new(usize::MAX),
                url: url.to_owned(),
            }),
        }
    }

    pub(crate) fn url(&self) -> &str {
        &self.servers.url
    }

    // the name of the connection in the server monitor shows the app and which part of it, tests have no app
    pub(crate) async fn connect(&self, role: &str) -> Result<Connection, Exception> {
        let name = system::app().map_or_else(|| role.to_owned(), |app| format!("{app}:{role}"));
        let Servers { addresses, next, max_payload, url } = self.servers.as_ref();
        let start = next.fetch_add(1, Ordering::Relaxed);
        let mut error = None;
        for index in 0..addresses.len() {
            let (host, port) = &addresses[(start + index) % addresses.len()];
            let connect = async { Connection::login(tcp::connect((host.as_str(), *port)).await?, &name).await };
            match timeout(CONNECT_TIMEOUT, connect).await {
                Ok(Ok(connection)) => {
                    max_payload.store(connection.max_payload, Ordering::Relaxed);
                    return Ok(connection);
                }
                Ok(Err(err)) => error = Some(exception!(source = err, "failed to connect, server={host}:{port}")),
                Err(_elapsed) => error = Some(exception!("connect timed out, server={host}:{port}")),
            }
        }
        let error = error.expect("url has at least one server");
        Err(exception!(code = NATS_ERROR, source = error, "failed to connect to nats, url={url}"))
    }

    pub(crate) fn check_size(&self, headers: &[(&str, &str)], payload: &[u8]) -> Result<(), Exception> {
        check_size(headers, payload, self.servers.max_payload.load(Ordering::Relaxed))
    }

    // for setup, which is rare: a connection per request
    pub(crate) async fn request(&self, subject: &str, payload: &[u8]) -> Result<Message, Exception> {
        let mut connection = self.connect("setup").await?;
        let result = timeout(REQUEST_TIMEOUT, connection.request(subject, payload)).await;
        result.unwrap_or_else(|_elapsed| Err(exception!("timed out after {REQUEST_TIMEOUT:?}"))).map_err(|err| {
            exception!(code = NATS_ERROR, source = err, "nats request failed, subject={subject}, url={}", self.url())
        })
    }
}

fn parse_address(address: &str) -> (String, u16) {
    let address = address.trim();
    let address = address.strip_prefix("nats://").unwrap_or(address);
    assert!(
        !address.is_empty() && !address.contains(['/', '@']),
        "nats url must be nats://host:port[,nats://host:port], tls and credentials are not supported"
    );
    match address.rsplit_once(':') {
        Some((host, port)) => {
            (host.to_owned(), port.parse().unwrap_or_else(|err| panic!("failed to parse nats url, error={err}")))
        }
        None => (address.to_owned(), 4222),
    }
}

#[cfg(test)]
mod tests {
    use super::Client;

    fn addresses(url: &str) -> Vec<(String, u16)> {
        Client::new(url).servers.addresses.clone()
    }

    #[test]
    fn parse_url() {
        assert_eq!(addresses("nats://nats.test:4223"), [("nats.test".to_owned(), 4223)]);
        assert_eq!(addresses("nats.test"), [("nats.test".to_owned(), 4222)]);
        assert_eq!(
            addresses("nats://nats-0.nats:4222, nats://nats-1.nats"),
            [("nats-0.nats".to_owned(), 4222), ("nats-1.nats".to_owned(), 4222)]
        );
    }

    #[test]
    #[should_panic(expected = "tls and credentials are not supported")]
    fn parse_url_with_credentials() {
        addresses("nats://user:password@nats.test:4222");
    }

    #[test]
    #[should_panic(expected = "tls and credentials are not supported")]
    fn parse_tls_url() {
        addresses("tls://nats.test:4222");
    }
}
