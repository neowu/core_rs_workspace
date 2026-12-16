use std::any::type_name;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_nats::Client;
use async_nats::HeaderName;
use async_nats::HeaderValue;
use async_nats::jetstream;
use async_nats::jetstream::AckKind;
use async_nats::jetstream::Context;
use async_nats::jetstream::consumer::AckPolicy;
use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull::Batch;
use async_nats::jetstream::consumer::pull::Config;
use framework::api::ApiDefinition;
use framework::api::ApiType;
use framework::api::TypeRefFn;
use framework::console;
use framework::context;
use framework::exception;
use framework::exception::Exception;
use framework::json::from_json;
use framework::log;
use framework::metrics::Counter;
use framework::metrics::Metrics;
use framework::stats;
use framework::task::TaskExecutor;
use framework::time::DateTime;
use framework::validate::Validator;
use futures::FutureExt as _;
use futures::StreamExt as _;
use serde::de::DeserializeOwned;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::time;
use tokio_util::sync::CancellationToken;

use crate::CLIENT;
use crate::REF_ID;
use crate::Subject;
use crate::error_code::NATS_ACK_FAILED;
use crate::error_code::NATS_INVALID_MESSAGE;

// decoded message handed to call-site handlers; the framework works with the raw jetstream message.
pub struct Message<T> {
    pub subject: String,
    pub payload: T,
}

#[derive(Clone, Copy)]
pub struct ConsumerConfig {
    // max in-flight message handlers (semaphore size).
    pub max_concurrency: usize,
    pub batch_max_messages: usize,
    pub batch_max_wait: Duration,
}

impl Default for ConsumerConfig {
    fn default() -> ConsumerConfig {
        ConsumerConfig { max_concurrency: 100, batch_max_messages: 1000, batch_max_wait: Duration::from_secs(1) }
    }
}

#[derive(Clone, Copy)]
pub struct BatchConsumerConfig {
    pub batch_max_messages: usize,
    pub batch_max_wait: Duration,
}

impl Default for BatchConsumerConfig {
    fn default() -> BatchConsumerConfig {
        BatchConsumerConfig { batch_max_messages: 1000, batch_max_wait: Duration::from_secs(1) }
    }
}

// the framework bounds in-flight messages itself, the server must not throttle below that.
const UNLIMITED: i64 = -1;

// shared by every consumer in the process, an app with several consumers reports one stat
static MESSAGE_HANDLERS: Counter = Counter::new();

/// Peak in-flight handlers of all consumers between collections, added once by `System::add_metrics`.
pub fn consumer_metrics() -> impl Fn(&mut Metrics) + Send + 'static {
    |metrics| metrics.add_stat("active_message_handlers", MESSAGE_HANDLERS.max() as u64)
}

type MessageHandler<S> = Box<dyn Fn(jetstream::Message, S) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;
type Queued<'a, S> = (&'static str, &'a MessageHandler<S>, jetstream::Message);

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

// one durable pull consumer over a stream that may carry several subject types, each with its own handler;
// messages are pulled in batches and processed in their own task (bounded by a semaphore) that acks itself
pub struct Consumer<S> {
    context: Context,
    stream: &'static str,
    durable: &'static str,
    handlers: HashMap<&'static str, MessageHandler<S>>,
    types: Vec<(&'static str, TypeRefFn)>,
    config: ConsumerConfig,
}

impl<S> Consumer<S>
where
    S: Clone + Send + Sync + 'static,
{
    pub fn new(client: Client, stream: &'static str, durable: &'static str, config: ConsumerConfig) -> Consumer<S> {
        Consumer {
            context: jetstream::new(client),
            stream,
            durable,
            handlers: HashMap::new(),
            types: Vec::new(),
            config,
        }
    }

    pub fn add_handler<H, Fut, M>(&mut self, subject: &Subject<M>, handler: H)
    where
        H: Fn(S, Message<M>) -> Fut + Copy + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Exception>> + Send + 'static,
        M: ApiType + DeserializeOwned + Validator + Send + 'static,
    {
        self.types.push((subject.name, M::type_ref));
        let wrapper: MessageHandler<S> = Box::new(move |raw, state| Box::pin(handle_message(raw, handler, state)));
        self.handlers.insert(subject.name, wrapper);
    }

    /// The subjects of the handlers added so far, added by `System::add_api`.
    pub fn api(&self) -> impl FnOnce(&mut ApiDefinition) + 'static {
        let types = self.types.clone();
        move |api| {
            for (subject, r#type) in types {
                api.add_consumer(subject, r#type);
            }
        }
    }

    pub async fn start(self, state: S, shutdown_signal: CancellationToken) {
        let Consumer { context, stream, durable, handlers, config, .. } = self;
        let subjects: Vec<String> = handlers.keys().map(|subject| (*subject).to_owned()).collect();
        console!(
            "start nats consumer, server={}, stream={stream}, name={durable}, subjects={subjects:?}",
            context.client().server_info().server_name
        );

        let jetstream = context
            .get_stream(stream)
            .await
            .unwrap_or_else(|e| panic!("failed to get stream, stream={stream}, error={e:?}")); // fail fast on startup

        let consumer = jetstream
            .create_consumer(Config {
                durable_name: Some(durable.to_owned()),
                ack_policy: AckPolicy::Explicit,
                ack_wait: Duration::from_mins(30),
                max_ack_pending: UNLIMITED, // in-flight is bounded by one batch plus the semaphore
                filter_subjects: subjects,
                deliver_policy: DeliverPolicy::New,
                ..Default::default()
            })
            .await
            .expect("failed to create consumer"); // fail fast on startup

        let semaphore = Arc::new(Semaphore::new(config.max_concurrency));
        let executor = TaskExecutor::default();
        let dispatch = |permit: OwnedSemaphorePermit, (subject, handler, raw): Queued<'_, S>| {
            let task = handler(raw, state.clone());
            // never rejected: the executor is shut down after dispatching ends
            let _ = executor.spawn(subject, async move {
                let _permit = permit; // held until the handler (and its ack) completes
                task.await;
            });
        };

        // a batch is read to its end without waiting on permits, queueing what no permit is free for, and what is
        // left queued at shutdown is nak'd: no pulled message is stranded, see spec/nats.md
        let mut queue: VecDeque<Queued<'_, S>> = VecDeque::new();
        while !shutdown_signal.is_cancelled() {
            let mut batch = match consumer
                .batch()
                .max_messages(config.batch_max_messages)
                .expires(config.batch_max_wait)
                .messages()
                .await
            {
                Ok(batch) => batch,
                Err(e) => {
                    console!("ERROR failed to fetch messages, error={e:?}");
                    shutdown_signal.run_until_cancelled(time::sleep(Duration::from_secs(5))).await;
                    continue;
                }
            };

            loop {
                tokio::select! {
                    message = batch.next() => match message {
                        Some(Ok(raw)) => {
                            if let Some((subject, handler)) = handlers.get_key_value(raw.subject.as_str()) {
                                queue.push_back((*subject, handler, raw));
                            } else {
                                console!("WARN no handler registered, subject={}", raw.subject);
                                nak(&raw, Some(Duration::from_mins(1))).await;
                            }
                        }
                        Some(Err(e)) => console!("ERROR failed to read message, error={e:?}"),
                        None => break,
                    },
                    // dispatch while reading: on a quiet stream a batch only ends at expires, so waiting for its
                    // end would delay every message by up to batch_max_wait
                    permit = Arc::clone(&semaphore).acquire_owned(), if !queue.is_empty() => {
                        dispatch(permit.expect("semaphore should not close"), queue.pop_front().expect("queue is not empty"));
                    }
                }
            }

            while !queue.is_empty() {
                tokio::select! {
                    permit = Arc::clone(&semaphore).acquire_owned() => {
                        dispatch(permit.expect("semaphore should not close"), queue.pop_front().expect("queue is not empty"));
                    }
                    () = shutdown_signal.cancelled() => break,
                }
            }
        }

        // graceful shutdown: what is not dispatched is nak'd for immediate redelivery, in-flight handlers are
        // waited for, and those over the timeout are abandoned (redelivered after ack_wait)
        for (_, _, raw) in queue {
            nak(&raw, None).await;
        }
        if let Some(abandoned) = executor.shutdown(SHUTDOWN_TIMEOUT).await {
            console!("WARN message still running after shutdown timeout, abandoned, messages={abandoned:?}");
        }

        console!(
            "nats consumer stopped, stream={stream}, name={durable}, subjects={:?}",
            consumer.cached_info().config.filter_subjects
        );
    }
}

fn handle_message<H, S, M, Fut>(raw: jetstream::Message, handler: H, state: S) -> impl Future<Output = ()>
where
    H: Fn(S, Message<M>) -> Fut,
    Fut: Future<Output = Result<(), Exception>>,
    M: DeserializeOwned + Validator,
{
    let ref_id = header(&raw, REF_ID).map(|id| vec![id.to_owned()]);
    log::action("message", ref_id, async move {
        let _counter = MESSAGE_HANDLERS.increase();
        let subject = raw.subject.to_string();
        context!(subject = &subject, fn = type_name::<H>());
        let payload = String::from_utf8_lossy(&raw.payload);
        log!("[message] payload={payload}");
        if let Some(timestamp) = timestamp(&raw) {
            log!("[message] timestamp={}", timestamp.to_rfc3339());
            let lag = (DateTime::now() - timestamp).as_nanos();
            if lag > 0 {
                stats!(nats_consumer_lag = lag);
            }
        }
        if let Some(client) = header(&raw, CLIENT) {
            context!(client = client);
        }
        stats!(nats_read_messages = 1, nats_read_bytes = raw.payload.len());
        let result = match decode::<M>(&payload) {
            Ok(payload) => handler(state, Message { subject, payload }).await,
            Err(e) => Err(e),
        };
        // always ack (at-most-once): log ack failures but never block redelivery on handler errors.
        if let Err(e) = raw.ack().await {
            log!(
                exception = exception!(
                    code = NATS_ACK_FAILED,
                    source = Exception::from_dyn(e.as_ref()),
                    "failed to ack message"
                )
            );
        }
        result
    })
    .map(drop)
}

// one durable pull consumer for a single subject/type, one active instance per durable. One task pulls a
// batch, hands it to one handler, then acks the latest message, which covers the batch under AckPolicy::All
pub struct BatchConsumer<S, M, H> {
    context: Context,
    stream: &'static str,
    durable: &'static str,
    subject: &'static str,
    handler: H,
    config: BatchConsumerConfig,
    _marker: PhantomData<fn(S, M)>,
}

impl<S, M, H, Fut> BatchConsumer<S, M, H>
where
    S: Clone + Send + Sync + 'static,
    M: ApiType + DeserializeOwned + Validator + Send + 'static,
    H: Fn(S, Vec<Message<M>>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), Exception>> + Send + 'static,
{
    pub fn new(
        client: Client,
        stream: &'static str,
        durable: &'static str,
        subject: &Subject<M>,
        handler: H,
        config: BatchConsumerConfig,
    ) -> BatchConsumer<S, M, H> {
        BatchConsumer {
            context: jetstream::new(client),
            stream,
            durable,
            subject: subject.name,
            handler,
            config,
            _marker: PhantomData,
        }
    }

    /// The subject it consumes, added by `System::add_api`.
    pub fn api(&self) -> impl FnOnce(&mut ApiDefinition) + 'static {
        let subject = self.subject;
        move |api| api.add_consumer(subject, M::type_ref)
    }

    pub async fn start(self, state: S, shutdown_signal: CancellationToken) {
        let BatchConsumer { context, stream, durable, subject, handler, config, .. } = self;

        console!(
            "start nats batch consumer, server={}, stream={stream}, name={durable}, subject={subject}",
            context.client().server_info().server_name
        );

        let jetstream = context
            .get_stream(stream)
            .await
            .unwrap_or_else(|e| panic!("failed to get stream, stream={stream}, error={e:?}")); // fail fast on startup

        let consumer = jetstream
            .create_consumer(Config {
                durable_name: Some(durable.to_owned()),
                filter_subject: subject.to_owned(),
                ack_policy: AckPolicy::All, // also acks messages another instance of the durable is processing
                ack_wait: Duration::from_mins(30),
                max_ack_pending: UNLIMITED, // in-flight is one batch; the server default (1000) caps the batch
                deliver_policy: DeliverPolicy::New,
                ..Default::default()
            })
            .await
            .expect("failed to create consumer"); // fail fast on startup

        // single task; a batch always completes before the next check, so shutdown is inherently graceful.
        while !shutdown_signal.is_cancelled() {
            match consumer
                .batch()
                .max_messages(config.batch_max_messages)
                .expires(config.batch_max_wait)
                .messages()
                .await
            {
                Ok(batch) => {
                    let raw_messages = read_batch(batch, subject).await;
                    if !raw_messages.is_empty() {
                        handle_batch(subject, &raw_messages, &handler, state.clone()).await;
                    }
                }
                Err(e) => {
                    console!("ERROR failed to fetch messages, subject={subject}, error={e:?}");
                    shutdown_signal.run_until_cancelled(time::sleep(Duration::from_secs(5))).await;
                }
            }
        }

        console!("nats batch consumer stopped, stream={stream}, name={durable}, subject={subject}");
    }
}

async fn read_batch(mut batch: Batch, subject: &str) -> Vec<jetstream::Message> {
    let mut raw_messages = Vec::new();
    while let Some(result) = batch.next().await {
        match result {
            Ok(message) => raw_messages.push(message),
            Err(e) => {
                console!("ERROR failed to read message, subject={subject}, error={e:?}");
            }
        }
    }
    raw_messages
}

fn handle_batch<H, S, M, Fut>(
    subject: &'static str,
    raw_messages: &[jetstream::Message],
    handler: &H,
    state: S,
) -> impl Future<Output = ()>
where
    H: Fn(S, Vec<Message<M>>) -> Fut,
    Fut: Future<Output = Result<(), Exception>>,
    M: DeserializeOwned + Validator,
{
    let ref_id: Option<Vec<String>> = raw_messages
        .iter()
        .map(|raw| header(raw, REF_ID).map(str::to_owned))
        .collect::<Option<HashSet<String>>>()
        .map(|set| set.into_iter().collect::<Vec<String>>());
    log::action("message", ref_id, async move {
        let _counter = MESSAGE_HANDLERS.increase();
        context!(subject = subject, fn = type_name::<H>());
        if let Some(client) = raw_messages
            .iter()
            .map(|raw| header(raw, CLIENT).map(str::to_owned))
            .collect::<Option<HashSet<String>>>()
            .map(|set| set.into_iter().collect::<Vec<String>>())
        {
            context!(client = client);
        }
        let mut bytes = 0;
        let mut messages: Vec<Message<M>> = Vec::with_capacity(raw_messages.len());
        for raw in raw_messages {
            bytes += raw.payload.len();
            let payload = String::from_utf8_lossy(&raw.payload);
            log!("[message] payload={}", &payload);
            match decode::<M>(&payload) {
                Ok(payload) => messages.push(Message { payload, subject: raw.subject.to_string() }),
                Err(e) => {
                    log!(exception = e);
                }
            }
        }
        stats!(nats_read_messages = messages.len(), nats_read_bytes = bytes);
        if let Some(timestamp) = raw_messages.first().and_then(timestamp) {
            log!("[message] timestamp={}", timestamp.to_rfc3339());
            let lag = (DateTime::now() - timestamp).as_nanos();
            if lag > 0 {
                stats!(nats_consumer_lag = lag);
            }
        }

        let result = handler(state, messages).await;
        // ack the latest only; AckPolicy::All acks the whole batch. always ack regardless of result.
        if let Some(raw) = raw_messages.last()
            && let Err(e) = raw.ack().await
        {
            log!(
                exception = exception!(
                    code = NATS_ACK_FAILED,
                    source = Exception::from_dyn(e.as_ref()),
                    "failed to ack message"
                )
            );
        }
        result
    })
    .map(drop)
}

// an invalid message is skipped as an undecodable one
fn decode<M>(payload: &str) -> Result<M, Exception>
where
    M: DeserializeOwned + Validator,
{
    let message: M = from_json(payload)
        .map_err(|e| exception!(code = NATS_INVALID_MESSAGE, source = e, "failed to decode message"))?;
    message.validate().map_err(|e| exception!(code = NATS_INVALID_MESSAGE, source = e, "invalid message"))?;
    Ok(message)
}

async fn nak(raw: &jetstream::Message, delay: Option<Duration>) {
    if let Err(e) = raw.ack_with(AckKind::Nak(delay)).await {
        console!("ERROR failed to nak message, error={e:?}");
    }
}

// ref_id and client headers are set and consumed by the framework only.
fn header(raw: &jetstream::Message, name: HeaderName) -> Option<&str> {
    raw.headers.as_ref()?.get(name).map(HeaderValue::as_str)
}

// info() carries the server-side publish time; best-effort, used only for lag.
fn timestamp(raw: &jetstream::Message) -> Option<DateTime> {
    let info = raw.info().ok()?;
    DateTime::from_unix_timestamp_nanos(info.published.unix_timestamp_nanos()).ok()
}
