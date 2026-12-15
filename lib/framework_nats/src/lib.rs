use std::marker::PhantomData;

use async_nats::ConnectOptions;
use async_nats::HeaderMap;
use async_nats::HeaderName;
use framework::console;
use framework::log;
use framework::system;

pub mod appender;
pub mod consumer;
pub mod producer;
pub mod service;

// callers use these through framework_nats, without depending on async-nats directly
pub use async_nats::Client;
pub use async_nats::jetstream;

pub mod error_code {
    use framework::exception::ErrorCode;

    pub(crate) const NATS_INVALID_MESSAGE: ErrorCode = ErrorCode::new("NATS_INVALID_MESSAGE");
    pub const NATS_NO_RESPONDERS: ErrorCode = ErrorCode::new("NATS_NO_RESPONDERS");
    pub const NATS_TIMEOUT: ErrorCode = ErrorCode::new("NATS_TIMEOUT");
    pub(crate) const NATS_ACK_FAILED: ErrorCode = ErrorCode::new("NATS_ACK_FAILED");
}

pub struct Subject<T> {
    pub name: &'static str,
    _marker: PhantomData<T>,
}

impl<T> Subject<T> {
    pub const fn new(name: &'static str) -> Subject<T> {
        Subject { name, _marker: PhantomData }
    }
}

// HeaderName, not &str: a &str key is validated and copied into a new HeaderName on every lookup
const REF_ID: HeaderName = HeaderName::from_static("ref_id");
const CLIENT: HeaderName = HeaderName::from_static("client");
const MESSAGE_TYPE: HeaderName = HeaderName::from_static("msg_type");

// one connection can be shared by services, service clients and producers within a process
pub async fn connect(url: &str) -> Client {
    console!("connect to nats, url={url}");
    let mut options = ConnectOptions::new();
    if let Some(app) = system::app() {
        options = options.name(app);
    }
    async_nats::connect_with_options(url, options).await.expect("failed to connect nats") // fail fast on startup
}

fn link_context() -> HeaderMap {
    let mut headers = HeaderMap::new();
    if let Some(app) = system::app() {
        headers.insert(CLIENT, app);
    }
    if let Some(ref_id) = log::current_action_id() {
        headers.insert(REF_ID, ref_id);
    }
    headers
}
