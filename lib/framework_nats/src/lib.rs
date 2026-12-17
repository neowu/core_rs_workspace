use std::marker::PhantomData;
use std::time::Duration;

use async_nats::ConnectOptions;
use async_nats::HeaderMap;
use async_nats::HeaderName;
use framework::api::ApiType;
use framework::console;
use framework::exception::Exception;
use framework::log;
use framework::system;
use framework::system::Running;
use framework::system::System;
use framework::validate::Validator;
use serde::de::DeserializeOwned;

use crate::consumer::BatchConsumer;
use crate::consumer::Consumer;
use crate::consumer::Message;

pub mod appender;
pub mod consumer;
pub mod producer;

// callers use these through framework_nats, without depending on async-nats directly
pub use async_nats::Client;
pub use async_nats::jetstream;

mod error_code {
    use framework::exception::ErrorCode;

    pub(crate) const NATS_INVALID_MESSAGE: ErrorCode = ErrorCode::new("NATS_INVALID_MESSAGE");
    pub(crate) const NATS_ACK_FAILED: ErrorCode = ErrorCode::new("NATS_ACK_FAILED");
    pub(crate) const NATS_LONG_CONSUMER_LAG: ErrorCode = ErrorCode::new("NATS_LONG_CONSUMER_LAG");
}

pub struct Subject<T> {
    // lint: expect(unused_pub) api for other workspaces
    pub name: &'static str,
    _marker: PhantomData<T>,
}

impl<T> Subject<T> {
    // lint: expect(unused_pub) api for other workspaces
    pub const fn new(name: &'static str) -> Subject<T> {
        Subject { name, _marker: PhantomData }
    }
}

// HeaderName, not &str: a &str key is validated and copied into a new HeaderName on every lookup
const REF_ID: HeaderName = HeaderName::from_static("ref_id");
const CLIENT: HeaderName = HeaderName::from_static("client");

// a message older than this when its handler starts is a warning, the consumer is falling behind
const LONG_CONSUMER_LAG_THRESHOLD: Duration = Duration::from_secs(30);

// one connection can be shared by consumers and producers within a process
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

/// Starts the consumer with its metrics and the subjects of its handlers listed in `GET /_sys/api`.
pub trait SystemNatsExt {
    // lint: expect(unused_pub) api for apps outside the workspace, the apps here only use batch consumers
    fn start_nats_consumer<S>(&mut self, consumer: Consumer<S>, state: S)
    where
        S: Clone + Send + Sync + 'static;

    fn start_nats_batch_consumer<S, M, H, Fut>(&mut self, consumer: BatchConsumer<S, M, H>, state: S)
    where
        S: Clone + Send + Sync + 'static,
        M: ApiType + DeserializeOwned + Validator + Send + 'static,
        H: Fn(S, Vec<Message<M>>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Exception>> + Send + 'static;
}

impl SystemNatsExt for System<Running> {
    fn start_nats_consumer<S>(&mut self, consumer: Consumer<S>, state: S)
    where
        S: Clone + Send + Sync + 'static,
    {
        self.add_metrics(consumer.metrics());
        self.add_api(consumer.api());
        self.start_service(|token| consumer.start(state, token));
    }

    fn start_nats_batch_consumer<S, M, H, Fut>(&mut self, consumer: BatchConsumer<S, M, H>, state: S)
    where
        S: Clone + Send + Sync + 'static,
        M: ApiType + DeserializeOwned + Validator + Send + 'static,
        H: Fn(S, Vec<Message<M>>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Exception>> + Send + 'static,
    {
        self.add_metrics(consumer.metrics());
        self.add_api(consumer.api());
        self.start_service(|token| consumer.start(state, token));
    }
}
