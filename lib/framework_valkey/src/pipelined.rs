//! Prototype: all callers share a few connections and write without waiting for earlier replies, see
//! memo/research/valkey_io_uring.md. Linux only.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use framework::console;
use framework::exception;
use framework::exception::Exception;
use framework::log;
use framework::span;
use framework::stats;
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::oneshot;

use crate::error_code::VALKEY_ERROR;
use crate::pipelined::connect::Connector;
use crate::pipelined::epoll::Epoll;
use crate::pipelined::inbox::Inbox;
use crate::pipelined::inbox::Message;
use crate::pipelined::pipeline::Command;
use crate::pipelined::uring::Uring;
use crate::resp;
use crate::resp::Value;

mod backend;
mod connect;
mod driver;
mod epoll;
mod inbox;
mod pipeline;
mod tokio_task;
mod uring;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    // an io thread on io_uring, panics at startup if the host blocks it (kubernetes RuntimeDefault seccomp does)
    IoUring,
    // the same io thread on epoll
    Epoll,
    // no io thread, tasks on the current tokio runtime
    Tokio,
}

// lint: expect(unused_pub) prototype, api for other workspaces
pub struct PipelinedConfig {
    pub url: String,
    pub user: String,
    pub password: String,
    pub client: &'static str,
    // from the call to its reply, connect included
    pub timeout: Duration,
    pub connections: usize,
    // commands sent and not answered yet, per connection; 1 turns pipelining off
    pub max_in_flight: usize,
    pub transport: Transport,
}

impl Default for PipelinedConfig {
    fn default() -> PipelinedConfig {
        PipelinedConfig {
            url: "valkey://localhost:6379".to_owned(),
            user: "default".to_owned(),
            password: String::new(),
            client: "",
            timeout: Duration::from_secs(5),
            connections: 1,
            max_in_flight: 1024,
            transport: Transport::IoUring,
        }
    }
}

enum Sender {
    Thread(Arc<Inbox>),
    Tasks { tasks: Vec<UnboundedSender<Command>>, next: AtomicUsize },
}

// lint: expect(unused_pub) prototype, api for other workspaces
pub struct PipelinedValkey {
    sender: Sender,
    timeout: Duration,
    url: &'static str,
}

impl PipelinedValkey {
    // lint: expect(unused_pub) prototype, api for other workspaces
    pub fn new(config: PipelinedConfig) -> PipelinedValkey {
        console!("create pipelined valkey client, url={}, transport={:?}", config.url, config.transport);
        assert!(config.connections > 0, "connections must be positive");
        assert!(config.max_in_flight > 0, "max_in_flight must be positive");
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
        let connector = Arc::new(Connector {
            host: host.to_owned(),
            port,
            user: config.user,
            password: config.password,
            client: config.client,
            timeout: config.timeout,
        });
        let sender = Sender::start(config.transport, connector, config.connections, config.max_in_flight);
        PipelinedValkey { sender, timeout: config.timeout, url: config.url.leak() }
    }

    // lint: expect(unused_pub) prototype, api for other workspaces
    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, Exception> {
        let _span = span!("valkey");
        log!("get, key={key}");
        let value = self.execute(&[b"GET", key.as_bytes()]).await?.into_string()?;
        stats!(valkey_read_keys = if value.is_some() { 1 } else { 0 });
        Ok(value)
    }

    // lint: expect(unused_pub) prototype, api for other workspaces
    pub async fn set(&self, key: &str, value: &[u8], expiration: Option<Duration>) -> Result<(), Exception> {
        let _span = span!("valkey");
        log!("set, key={key}, expiration={expiration:?}");
        let expiration = expiration.map(|expiration| expiration.as_millis().to_string());
        let mut command: Vec<&[u8]> = Vec::from([b"SET".as_slice(), key.as_bytes(), value]);
        if let Some(expiration) = &expiration {
            command.extend([b"PX", expiration.as_bytes()]);
        }
        self.execute(&command).await?;
        stats!(valkey_write_keys = 1);
        Ok(())
    }

    // return true if deleted
    // lint: expect(unused_pub) prototype, api for other workspaces
    pub async fn delete(&self, key: &str) -> Result<bool, Exception> {
        let _span = span!("valkey");
        log!("delete, key={key}");
        let deleted = self.execute(&[b"DEL", key.as_bytes()]).await?.into_integer()?;
        stats!(valkey_write_keys = deleted);
        Ok(deleted != 0)
    }

    // return the value after the increment, a missing key counts from 0
    // lint: expect(unused_pub) prototype, api for other workspaces
    pub async fn increase(&self, key: &str, increment: i64) -> Result<i64, Exception> {
        let _span = span!("valkey");
        log!("increase, key={key}, increment={increment}");
        let value =
            self.execute(&[b"INCRBY", key.as_bytes(), increment.to_string().as_bytes()]).await?.into_integer()?;
        stats!(valkey_write_keys = 1);
        Ok(value)
    }

    // the only await of the client: the io side answers through the channel, which a plain thread could block on too
    async fn execute(&self, args: &[&[u8]]) -> Result<Value, Exception> {
        let mut request = Vec::with_capacity(args.iter().map(|arg| arg.len() + 16).sum());
        resp::encode(&mut request, args);
        let (reply, receiver) = oneshot::channel();
        self.sender.send(Command { request, reply, deadline: Instant::now() + self.timeout });

        let value = receiver
            .await
            .unwrap_or_else(|_| Err(exception!(code = VALKEY_ERROR, "valkey client is stopped")))
            .map_err(|err| exception!(code = VALKEY_ERROR, "{}, url={}", err.message, self.url))?;
        if let Value::Error(error) = value {
            return Err(exception!(code = VALKEY_ERROR, "failed to call valkey, url={}, error={error}", self.url));
        }
        Ok(value)
    }
}

impl Sender {
    fn start(transport: Transport, connector: Arc<Connector>, connections: usize, max_in_flight: usize) -> Sender {
        let start = match transport {
            Transport::IoUring => driver::start::<Uring>,
            Transport::Epoll => driver::start::<Epoll>,
            Transport::Tokio => {
                let start_task = |_| {
                    let (sender, commands) = mpsc::unbounded_channel();
                    tokio::spawn(tokio_task::run(Arc::clone(&connector), commands, max_in_flight));
                    sender
                };
                return Sender::Tasks { tasks: (0..connections).map(start_task).collect(), next: AtomicUsize::new(0) };
            }
        };
        let inbox = Arc::new(Inbox::new());
        start(Arc::clone(&inbox), connector, connections, max_in_flight)
            .unwrap_or_else(|err| panic!("failed to start valkey io thread, transport={transport:?}, error={err}"));
        Sender::Thread(inbox)
    }

    fn send(&self, command: Command) {
        match self {
            Sender::Thread(inbox) => inbox.push(Message::Command(command)),
            Sender::Tasks { tasks, next } => {
                let index = next.fetch_add(1, Ordering::Relaxed) % tasks.len();
                // fails if the runtime is shut down, dropping the command tells the caller
                let _result = tasks[index].send(command);
            }
        }
    }
}

impl Drop for Sender {
    // the io thread closes its connections and ends, tasks end with their channel
    fn drop(&mut self) {
        if let Sender::Thread(inbox) = self {
            inbox.push(Message::Stop);
        }
    }
}
