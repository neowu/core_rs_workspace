use std::any::type_name;
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::str::from_utf8;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use confluent_kafka::common::Error;
use confluent_kafka::common::header::Header as _;
use confluent_kafka::common::header::Headers as _;
use confluent_kafka::common::record::TimestampType;
use confluent_kafka::common::serialization::BytesDeserializer;
use confluent_kafka::consumer::Consumer as _;
use confluent_kafka::consumer::ConsumerConfig as KafkaConsumerConfig;
use confluent_kafka::consumer::ConsumerRecord;
use confluent_kafka::consumer::KafkaConsumer;
use confluent_kafka::consumer::OffsetCommitCallback;
use confluent_kafka::consumer::offset_commit_callback;
use framework::api::ApiDefinition;
use framework::api::ApiType;
use framework::api::TypeRefFn;
use framework::console;
use framework::context;
use framework::exception;
use framework::exception::Exception;
use framework::handler::Handler;
use framework::json::from_json;
use framework::log;
use framework::metrics::Counter;
use framework::metrics::Metrics;
use framework::stats;
use framework::time::DateTime;
use framework::validate::Validator;
use framework::warn;
use futures::FutureExt as _;
use futures::future::join_all;
use serde::de::DeserializeOwned;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::task::JoinSet;
use tokio::time;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::error_code::KAFKA_INVALID_MESSAGE;
use crate::error_code::KAFKA_LONG_CONSUMER_LAG;
use crate::header::CLIENT;
use crate::header::REF_ID;
use crate::topic::Topic;

// a message older than this when its handler starts is a warning, the consumer is falling behind
const LONG_CONSUMER_LAG_THRESHOLD: Duration = Duration::from_secs(30);

// decoded message handed to call-site handlers; the framework works with the raw record.
pub struct Message<T> {
    // lint: expect(unused_pub) api for other workspaces
    pub key: Option<String>,
    pub payload: T,
}

type Record = ConsumerRecord<Bytes, Bytes>;
type TopicHandler<S> = Box<dyn Fn(Arc<S>, Vec<Record>) -> JoinHandle<()> + Send + Sync>;

pub struct ConsumerConfig {
    // max in-flight handlers (semaphore size) across topics: each add_handler key group and each
    // add_bulk_handler call holds one permit.
    pub max_concurrency: usize,
    // a batch is collected until poll_max_wait_time or poll_max_records is reached; poll_max_records is
    // also the size of one fetch, so a batch holds less than twice of it
    pub poll_max_wait_time: Duration,
    pub poll_max_records: usize,
    // "latest" or "earliest", where to start when the group has no committed offset for a partition
    pub auto_offset_reset: &'static str,
}

impl Default for ConsumerConfig {
    fn default() -> ConsumerConfig {
        ConsumerConfig {
            max_concurrency: 100,
            poll_max_wait_time: Duration::from_secs(1),
            poll_max_records: 1000,
            auto_offset_reset: "latest",
        }
    }
}

pub struct MessageConsumer<S> {
    bootstrap_servers: String,
    config: KafkaConsumerConfig,
    handlers: HashMap<&'static str, TopicHandler<S>>,
    types: Vec<(&'static str, TypeRefFn)>,
    poll_max_wait_time: Duration,
    poll_max_records: usize,
    counter: Arc<Counter>,
    semaphore: Arc<Semaphore>,
}

impl<S> MessageConsumer<S>
where
    S: Send + Sync + 'static,
{
    // group_id usually be env!("CARGO_BIN_NAME")
    pub fn new(bootstrap_servers: String, group_id: &'static str, config: &ConsumerConfig) -> MessageConsumer<S> {
        // a zero wait would end every batch before its first poll, spinning the consume loop without reading
        assert!(!config.poll_max_wait_time.is_zero(), "poll_max_wait_time must be greater than 0");
        assert!(config.poll_max_records > 0, "poll_max_records must be greater than 0");
        // the client only supports the consumer group protocol (KIP-848), brokers must be 4.0+
        let props = HashMap::from([
            ("bootstrap.servers".to_owned(), bootstrap_servers.clone()),
            ("group.id".to_owned(), group_id.to_owned()),
            ("group.protocol".to_owned(), "consumer".to_owned()),
            ("enable.auto.commit".to_owned(), "false".to_owned()),
            ("auto.offset.reset".to_owned(), config.auto_offset_reset.to_owned()),
            ("max.poll.records".to_owned(), config.poll_max_records.to_string()),
        ]);
        MessageConsumer {
            bootstrap_servers,
            config: KafkaConsumerConfig::new(&props).expect("failed to create consumer config"),
            handlers: HashMap::new(),
            types: Vec::new(),
            poll_max_wait_time: config.poll_max_wait_time,
            poll_max_records: config.poll_max_records,
            counter: Arc::default(),
            semaphore: Arc::new(Semaphore::new(config.max_concurrency)),
        }
    }

    pub(crate) fn metrics(&self) -> impl Fn(&mut Metrics) + Send + 'static {
        let counter = Arc::clone(&self.counter);
        move |metrics| metrics.add_stat("active_message_handlers", counter.max() as u64)
    }

    pub(crate) fn api(&self) -> impl FnOnce(&mut ApiDefinition) + 'static {
        let types = self.types.clone();
        move |api| {
            for (topic, r#type) in types {
                api.add_consumer(topic, r#type);
            }
        }
    }

    /// Registers an `async fn(&S, Message<M>) -> Result<(), Exception>` handler.
    // lint: expect(unused_pub) api for other workspaces
    pub fn add_handler<H, M>(&mut self, topic: &Topic<M>, handler: H)
    where
        H: for<'a> Handler<'a, S, Message<M>> + Copy,
        M: ApiType + DeserializeOwned + Validator + Send + 'static,
    {
        let topic = topic.name;
        self.types.push((topic, M::type_ref));
        let counter = Arc::clone(&self.counter);
        let semaphore = Arc::clone(&self.semaphore);
        let wrapper: TopicHandler<S> = Box::new(move |state: Arc<S>, messages: Vec<Record>| {
            tokio::spawn(handle_messages(topic, handler, state, messages, Arc::clone(&counter), Arc::clone(&semaphore)))
        });

        self.handlers.insert(topic, wrapper);
    }

    /// Registers an `async fn(&S, Vec<Message<M>>) -> Result<(), Exception>` handler.
    pub fn add_bulk_handler<H, M>(&mut self, topic: &Topic<M>, handler: H)
    where
        H: for<'a> Handler<'a, S, Vec<Message<M>>> + Copy,
        M: ApiType + DeserializeOwned + Validator + Send + 'static,
    {
        let topic = topic.name;
        self.types.push((topic, M::type_ref));
        let counter = Arc::clone(&self.counter);
        let semaphore = Arc::clone(&self.semaphore);
        let wrapper: TopicHandler<S> = Box::new(move |state: Arc<S>, messages: Vec<Record>| {
            tokio::spawn(handle_bulk_messages(
                topic,
                handler,
                state,
                messages,
                Arc::clone(&counter),
                Arc::clone(&semaphore),
            ))
        });

        self.handlers.insert(topic, wrapper);
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn start(self, state: Arc<S>, shutdown_signal: CancellationToken) {
        let topics: Vec<&str> = self.handlers.keys().copied().collect();
        console!("start kafka consumer, broker={}, topics={:?}", self.bootstrap_servers, topics);

        // fail fast on startup
        let mut consumer = KafkaConsumer::new(self.config, BytesDeserializer::new(), BytesDeserializer::new())
            .expect("failed to create consumer");
        consumer
            .subscribe_with_topics(topics.iter().map(|&topic| topic.to_owned()).collect())
            .await
            .expect("failed to subscribe topic");

        // the broker's answer to a commit arrives later; without a callback the client reports a rejected commit
        // via the log crate, which is compiled out in release. callbacks run in the next poll / commit / close
        let commit_callback: Arc<dyn OffsetCommitCallback> =
            Arc::new(offset_commit_callback::new(|_offsets, error| {
                if let Some(e) = error {
                    console!("ERROR failed to commit messages, error={e:?}");
                }
                Ok(())
            }));

        while !shutdown_signal.is_cancelled() {
            let mut topic_messages = HashMap::new();
            let result = poll_message_groups(
                &mut consumer,
                &mut topic_messages,
                self.poll_max_wait_time,
                self.poll_max_records,
                &shutdown_signal,
            )
            .await;

            // messages polled before an error are still handled, otherwise the next commit would skip them
            if !topic_messages.is_empty() {
                dispatch(&self.handlers, &state, topic_messages).await;
                // sends the commit without waiting for the broker, close waits for the last one
                if let Err(e) = consumer.commit_async_with_callback(Arc::clone(&commit_callback)).await {
                    console!("ERROR failed to commit messages, error={e:?}");
                }
            }

            if let Err(e) = result {
                console!("ERROR failed to poll messages, error={e:?}");
                shutdown_signal.run_until_cancelled(time::sleep(Duration::from_secs(5))).await;
            }
        }

        // leaves the group, so the partitions are reassigned without waiting for the session timeout
        if let Err(e) = consumer.close().await {
            console!("ERROR failed to close consumer, error={e:?}");
        }
        console!("kafka consumer stopped, topics={:?}", topics);
    }
}

async fn dispatch<S>(
    handlers: &HashMap<&'static str, TopicHandler<S>>,
    state: &Arc<S>,
    topic_messages: HashMap<String, Vec<Record>>,
) {
    let mut handles = Vec::with_capacity(topic_messages.len());
    for (topic, messages) in topic_messages {
        if let Some(handler) = handlers.get(topic.as_str()) {
            handles.push(handler(Arc::clone(state), messages).map(move |handle_result| (topic, handle_result)));
        }
    }
    for (topic, handle_result) in join_all(handles).await {
        if let Err(e) = handle_result {
            console!("ERROR message handler panicked, topic={topic}, error={e:?}");
        }
    }
}

// collects until max_records, max_wait_time, or shutdown; a poll dropped by shutdown consumes no record
async fn poll_message_groups(
    consumer: &mut KafkaConsumer<Bytes, Bytes>,
    messages: &mut HashMap<String, Vec<Record>>,
    max_wait_time: Duration,
    max_records: usize,
    shutdown_signal: &CancellationToken,
) -> Result<(), Error> {
    let deadline = Instant::now() + max_wait_time;
    let mut count = 0;
    while count < max_records {
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            break;
        }
        tokio::select! {
            result = consumer.poll(timeout) => {
                for record in result? {
                    messages.entry(record.topic().to_owned()).or_default().push(record);
                    count += 1;
                }
            }
            () = shutdown_signal.cancelled() => break,
        }
    }
    Ok(())
}

// the bulk handler holds one permit, as a key group does
async fn handle_bulk_messages<H, S, M>(
    topic: &'static str,
    handler: H,
    state: Arc<S>,
    raw_messages: Vec<Record>,
    counter: Arc<Counter>,
    semaphore: Arc<Semaphore>,
) where
    S: Send + Sync + 'static,
    H: for<'a> Handler<'a, S, Vec<Message<M>>>,
    M: DeserializeOwned + Validator + Send + 'static,
{
    // acquired outside the action, so the wait is not counted in its elapsed
    let _permit = semaphore.acquire().await.expect("semaphore should not close");
    let ref_id = header_values(&raw_messages, REF_ID);

    let _result = log::action("message", ref_id, async move {
        let _counter = counter.increase();
        context!(topic = topic, fn = type_name::<H>());
        let mut bytes = 0;
        let mut messages: Vec<Message<M>> = Vec::with_capacity(raw_messages.len());
        for raw in &raw_messages {
            let key = key(raw);
            let payload = payload(raw);
            log!("[message] key={:?}, payload={}", key, payload);
            bytes += payload.len();
            match decode::<M>(&payload) {
                Ok(payload) => messages.push(Message { key: key.map(Cow::into_owned), payload }),
                Err(e) => {
                    log!(exception = e);
                }
            }
        }
        stats!(kafka_read_messages = messages.len(), kafka_read_bytes = bytes);
        check_lag(raw_messages.iter().filter_map(timestamp).min());
        if let Some(clients) = header_values(&raw_messages, CLIENT) {
            context!(client = clients);
        }
        // the handler can be slow, don't hold the payloads next to the decoded messages
        drop(raw_messages);
        handler.handle(&state, messages).await
    })
    .await;
}

// messages with the same key are handled sequentially in order, each key group (or unkeyed message) runs in its
// own task, bounded by the consumer semaphore
async fn handle_messages<H, S, M>(
    topic: &'static str,
    handler: H,
    state: Arc<S>,
    messages: Vec<Record>,
    counter: Arc<Counter>,
    semaphore: Arc<Semaphore>,
) where
    S: Send + Sync + 'static,
    H: for<'a> Handler<'a, S, Message<M>> + Copy,
    M: DeserializeOwned + Validator + Send + 'static,
{
    let mut key_groups: HashMap<String, Vec<Record>> = HashMap::new();
    let mut groups: Vec<Vec<Record>> = Vec::new();
    for message in messages {
        if let Some(key) = key(&message) {
            key_groups.entry(key.into_owned()).or_default().push(message);
        } else {
            groups.push(vec![message]);
        }
    }
    groups.extend(key_groups.into_values());

    let mut handles = JoinSet::new();
    for group in groups {
        let permit = Arc::clone(&semaphore).acquire_owned().await.expect("semaphore should not close");
        let state = Arc::clone(&state);
        let counter = Arc::clone(&counter);
        handles.spawn(async move {
            let _permit = permit;
            let _counter = counter.increase();
            for message in group {
                handle_message(topic, handler, state.as_ref(), message).await;
            }
        });
    }
    // not join_all, which re-panics on the first panicked group and aborts the others mid-flight
    while let Some(result) = handles.join_next().await {
        if let Err(e) = result {
            console!("ERROR message handler panicked, topic={topic}, error={e:?}");
        }
    }
}

fn handle_message<H, S, M>(topic: &'static str, handler: H, state: &S, raw_message: Record) -> impl Future<Output = ()>
where
    H: for<'a> Handler<'a, S, Message<M>>,
    M: DeserializeOwned + Validator,
{
    let ref_id = header(&raw_message, REF_ID).map(|id| vec![id.to_owned()]);
    log::action("message", ref_id, async move {
        let key = key(&raw_message).map(Cow::into_owned);
        let payload = payload(&raw_message);
        context!(topic = topic, key = format!("{:?}", key), fn = type_name::<H>());
        log!("[message] payload={}", payload);
        stats!(kafka_read_messages = 1, kafka_read_bytes = payload.len());
        check_lag(timestamp(&raw_message));
        if let Some(client) = header(&raw_message, CLIENT) {
            context!(client = client);
        }
        let payload: M = decode(&payload)?;
        handler.handle(state, Message { key, payload }).await
    })
    .map(drop)
}

// an invalid message is skipped as an undecodable one
fn decode<M>(payload: &str) -> Result<M, Exception>
where
    M: DeserializeOwned + Validator,
{
    let message: M = from_json(payload)
        .map_err(|e| exception!(code = KAFKA_INVALID_MESSAGE, source = e, "failed to decode message"))?;
    message.validate().map_err(|e| exception!(code = KAFKA_INVALID_MESSAGE, source = e, "invalid message"))?;
    Ok(message)
}

// ref_id and client headers are set and consumed by the framework only.
fn header<'a>(message: &'a Record, name: &str) -> Option<&'a str> {
    // headers are framework-written utf8; from_utf8 borrows on the happy path, falling back to "".
    message.headers().last_header(name)?.value().map(|data| from_utf8(data).unwrap_or_default())
}

// distinct values across the batch, messages without the header are skipped
fn header_values(messages: &[Record], name: &str) -> Option<Vec<String>> {
    let values: HashSet<&str> = messages.iter().filter_map(|message| header(message, name)).collect();
    (!values.is_empty()).then(|| values.into_iter().map(str::to_owned).collect())
}

// lossy utf8 borrows valid text, so the logged and parsed payload is never copied
fn key(message: &Record) -> Option<Cow<'_, str>> {
    message.key().map(|key| String::from_utf8_lossy(key))
}

fn payload(message: &Record) -> Cow<'_, str> {
    message.value().map_or_default(|payload| String::from_utf8_lossy(payload))
}

// lag is the age of the message when its handler starts
fn check_lag(timestamp: Option<DateTime>) {
    let Some(timestamp) = timestamp else { return };
    log!("[message] timestamp={}", timestamp.to_rfc3339());
    let lag = DateTime::now() - timestamp;
    if lag.is_positive() {
        stats!(kafka_consumer_lag = lag.as_nanos());
        if lag.as_nanos().cast_unsigned() > LONG_CONSUMER_LAG_THRESHOLD.as_nanos() {
            warn!(error_code = KAFKA_LONG_CONSUMER_LAG, "consumer lag is too long, lag={lag:?}");
        }
    }
}

fn timestamp(message: &Record) -> Option<DateTime> {
    // LogAppendTime is the broker clock, not when the message was produced
    matches!(message.timestamp_type(), TimestampType::CreateTime)
        .then(|| DateTime::from_unix_timestamp_nanos(i128::from(message.timestamp()) * 1_000_000).ok())
        .flatten()
}
