use std::any::type_name;
use std::collections::HashSet;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use async_nats::Client;
use async_nats::jetstream;
use async_nats::jetstream::Context;
use async_nats::jetstream::consumer::AckPolicy;
use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull::Batch;
use async_nats::jetstream::consumer::pull::Config;
use framework::api::ApiDefinition;
use framework::api::ApiType;
use framework::console;
use framework::context;
use framework::exception;
use framework::exception::Exception;
use framework::log;
use framework::metrics::Counter;
use framework::metrics::Metrics;
use framework::stats;
use framework::time::DateTime;
use framework::validate::Validator;
use futures::FutureExt as _;
use futures::StreamExt as _;
use serde::de::DeserializeOwned;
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
pub struct BatchConsumerConfig {
    pub batch_max_messages: usize,
    pub batch_max_wait: Duration,
}

impl Default for BatchConsumerConfig {
    fn default() -> BatchConsumerConfig {
        BatchConsumerConfig { batch_max_messages: 1000, batch_max_wait: Duration::from_secs(1) }
    }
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
    counter: Arc<Counter>,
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
            counter: Arc::default(),
            _marker: PhantomData,
        }
    }

    /// Peak in-flight handlers of this consumer between collections, summed with the other consumers of the app.
    pub(crate) fn metrics(&self) -> impl Fn(&mut Metrics) + Send + 'static {
        let counter = Arc::clone(&self.counter);
        move |metrics| metrics.add_stat("active_message_handlers", counter.max() as u64)
    }

    /// The subject it consumes, added by `start_nats_batch_consumer`.
    pub(crate) fn api(&self) -> impl FnOnce(&mut ApiDefinition) + 'static {
        let subject = self.subject;
        move |api| api.add_consumer(subject, M::type_ref)
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn start(self, state: S, shutdown_signal: CancellationToken) {
        let BatchConsumer { context, stream, durable, subject, handler, config, counter, .. } = self;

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
                        handle_batch(subject, &raw_messages, &handler, state.clone(), &counter).await;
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
    counter: &Counter,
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
        let _counter = counter.increase();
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
