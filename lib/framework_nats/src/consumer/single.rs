use std::any::type_name;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_nats::Client;
use async_nats::jetstream;
use async_nats::jetstream::AckKind;
use async_nats::jetstream::Context;
use async_nats::jetstream::consumer::AckPolicy;
use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull::Config;
use framework::api::ApiDefinition;
use framework::api::ApiType;
use framework::api::TypeRefFn;
use framework::console;
use framework::context;
use framework::exception;
use framework::exception::Exception;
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
use crate::consumer::Message;
use crate::consumer::UNLIMITED;
use crate::consumer::decode;
use crate::consumer::header;
use crate::consumer::timestamp;
use crate::error_code::NATS_ACK_FAILED;

#[derive(Clone, Copy)]
// lint: expect(unused_pub) api for other workspaces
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

type MessageHandler<S> = Box<dyn Fn(jetstream::Message, S) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;
type Queued<'a, S> = (&'static str, &'a MessageHandler<S>, jetstream::Message);

// one durable pull consumer over a stream that may carry several subject types, each with its own handler;
// messages are pulled in batches and processed in their own task (bounded by a semaphore) that acks itself
pub struct Consumer<S> {
    context: Context,
    stream: &'static str,
    durable: &'static str,
    handlers: HashMap<&'static str, MessageHandler<S>>,
    types: Vec<(&'static str, TypeRefFn)>,
    config: ConsumerConfig,
    counter: Arc<Counter>,
}

impl<S> Consumer<S>
where
    S: Clone + Send + Sync + 'static,
{
    // lint: expect(unused_pub) api for other workspaces
    pub fn new(client: Client, stream: &'static str, durable: &'static str, config: ConsumerConfig) -> Consumer<S> {
        Consumer {
            context: jetstream::new(client),
            stream,
            durable,
            handlers: HashMap::new(),
            types: Vec::new(),
            config,
            counter: Arc::default(),
        }
    }

    // lint: expect(unused_pub) api for other workspaces
    pub fn add_handler<H, Fut, M>(&mut self, subject: &Subject<M>, handler: H)
    where
        H: Fn(S, Message<M>) -> Fut + Copy + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Exception>> + Send + 'static,
        M: ApiType + DeserializeOwned + Validator + Send + 'static,
    {
        self.types.push((subject.name, M::type_ref));
        let counter = Arc::clone(&self.counter);
        let wrapper: MessageHandler<S> =
            Box::new(move |raw, state| Box::pin(handle_message(raw, handler, state, Arc::clone(&counter))));
        self.handlers.insert(subject.name, wrapper);
    }

    /// Peak in-flight handlers of this consumer between collections, summed with the other consumers of the app.
    pub(crate) fn metrics(&self) -> impl Fn(&mut Metrics) + Send + 'static {
        let counter = Arc::clone(&self.counter);
        move |metrics| metrics.add_stat("active_message_handlers", counter.max() as u64)
    }

    // lint: expect(unused_pub) api for other workspaces
    pub fn api(&self) -> impl FnOnce(&mut ApiDefinition) + 'static {
        let types = self.types.clone();
        move |api| {
            for (subject, r#type) in types {
                api.add_consumer(subject, r#type);
            }
        }
    }

    // lint: expect(unused_pub) api for other workspaces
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
        if let Some(abandoned) = executor.shutdown(Duration::from_secs(30)).await {
            console!("WARN message still running after shutdown timeout, abandoned, messages={abandoned:?}");
        }

        console!(
            "nats consumer stopped, stream={stream}, name={durable}, subjects={:?}",
            consumer.cached_info().config.filter_subjects
        );
    }
}

fn handle_message<H, S, M, Fut>(
    raw: jetstream::Message,
    handler: H,
    state: S,
    counter: Arc<Counter>,
) -> impl Future<Output = ()>
where
    H: Fn(S, Message<M>) -> Fut,
    Fut: Future<Output = Result<(), Exception>>,
    M: DeserializeOwned + Validator,
{
    let ref_id = header(&raw, REF_ID).map(|id| vec![id.to_owned()]);
    log::action("message", ref_id, async move {
        let _counter = counter.increase();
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

async fn nak(raw: &jetstream::Message, delay: Option<Duration>) {
    if let Err(e) = raw.ack_with(AckKind::Nak(delay)).await {
        console!("ERROR failed to nak message, error={e:?}");
    }
}
