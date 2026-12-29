use std::any::type_name;
use std::collections::HashSet;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use framework::api::ApiDefinition;
use framework::api::ApiType;
use framework::console;
use framework::context;
use framework::handler::Handler;
use framework::log;
use framework::metrics::Counter;
use framework::metrics::Metrics;
use framework::stats;
use framework::validate::Validator;
use serde::de::DeserializeOwned;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use crate::client::Client;
use crate::consumer::RETRY_INTERVAL;
use crate::consumer::acker::Acker;
use crate::consumer::check_lag;
use crate::consumer::create_consumer;
use crate::consumer::decode;
use crate::consumer::puller::Puller;
use crate::header::CLIENT;
use crate::header::REF_ID;
use crate::link::Link;
use crate::protocol::Message;
use crate::subject::Subject;

#[derive(Clone, Copy)]
pub struct BatchConsumerConfig {
    pub batch_max_messages: usize,
    pub batch_max_wait: Duration,
    /// False loses the batch if the process or the connection fails before it is handled. It can't be changed for an
    /// existing durable.
    pub ack: bool,
}

impl Default for BatchConsumerConfig {
    fn default() -> BatchConsumerConfig {
        BatchConsumerConfig { batch_max_messages: 1000, batch_max_wait: Duration::from_secs(1), ack: true }
    }
}

// one durable pull consumer for a single subject/type; one task pulls a batch, hands it to one handler, then
// acks each of its messages in one write, unless the consumer has no ack
pub struct BatchConsumer<S, M, H> {
    client: Client,
    stream: &'static str,
    durable: &'static str,
    subject: &'static str,
    handler: H,
    config: BatchConsumerConfig,
    counter: Arc<Counter>,
    _marker: PhantomData<fn(S, M)>,
}

impl<S, M, H> BatchConsumer<S, M, H>
where
    S: Send + Sync + 'static,
    M: ApiType + DeserializeOwned + Validator + Send + 'static,
    H: for<'a> Handler<'a, S, Vec<M>>,
{
    /// Creates a batch consumer with an `async fn(&S, Vec<M>) -> Result<(), Exception>` handler.
    pub fn new(
        client: Client,
        stream: &'static str,
        durable: &'static str,
        subject: &Subject<M>,
        handler: H,
        config: BatchConsumerConfig,
    ) -> BatchConsumer<S, M, H> {
        BatchConsumer {
            client,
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
    pub async fn start(self, state: Arc<S>, shutdown_signal: CancellationToken) {
        let BatchConsumer { client, stream, durable, subject, handler, config, counter, .. } = self;

        console!("start nats batch consumer, url={}, stream={stream}, name={durable}, subject={subject}", client.url());

        create_consumer(&client, stream, durable, &[subject], config.ack, &shutdown_signal).await;

        let mut puller = Puller::new(&client, stream, durable, config.batch_max_messages, config.batch_max_wait);
        let acker = config.ack.then(|| Acker::start(Link::new(&client, &format!("{durable}:ack"))));

        // single task; a batch always completes before the next check, so shutdown is inherently graceful.
        while !shutdown_signal.is_cancelled() {
            let mut messages = Vec::new();
            let result = puller.pull_into(&mut messages).await;
            if !messages.is_empty() {
                let handle = handle_batch(acker.as_ref(), subject, &handler, state.as_ref(), messages, &counter);
                puller.keep_alive(handle).await;
            }
            if let Err(e) = result {
                console!("ERROR failed to pull messages, name={durable}, subject={subject}, error={e}");
                shutdown_signal.run_until_cancelled(sleep(RETRY_INTERVAL)).await;
            }
        }

        console!("nats batch consumer stopped, stream={stream}, name={durable}, subject={subject}");
    }
}

async fn handle_batch<H, S, M>(
    acker: Option<&Acker>,
    subject: &'static str,
    handler: &H,
    state: &S,
    messages: Vec<Message>,
    counter: &Counter,
) where
    H: for<'a> Handler<'a, S, Vec<M>>,
    M: DeserializeOwned + Validator,
{
    let ref_ids = distinct_headers(&messages, REF_ID);
    let _result = log::action("message", (!ref_ids.is_empty()).then_some(ref_ids), async move {
        let _counter = counter.increase();
        context!(subject = subject, fn = type_name::<H>());
        let clients = distinct_headers(&messages, CLIENT);
        if !clients.is_empty() {
            context!(client = clients);
        }
        let mut bytes = 0;
        let mut payloads: Vec<M> = Vec::with_capacity(messages.len());
        for message in &messages {
            bytes += message.payload.len();
            let payload = String::from_utf8_lossy(&message.payload);
            log!("[message] payload={payload}");
            match decode(&payload) {
                Ok(payload) => payloads.push(payload),
                Err(e) => {
                    log!(exception = e);
                }
            }
        }
        stats!(nats_read_messages = payloads.len(), nats_read_bytes = bytes);
        if let Some(message) = messages.first() {
            check_lag(message);
        }

        // the handler can be slow, don't hold the raw payloads next to the decoded ones
        let acks =
            acker.map(|acker| (acker, messages.into_iter().filter_map(|message| message.reply).collect::<Vec<_>>()));
        let result = handler.handle(state, payloads).await;
        if let Some((acker, subjects)) = acks {
            acker.ack(subjects).await;
        }
        result
    })
    .await;
}

// messages without the header are skipped, e.g. one sent outside an action has no ref id
fn distinct_headers(messages: &[Message], name: &str) -> Vec<String> {
    let values: HashSet<&str> = messages.iter().filter_map(|message| message.header(name)).collect();
    values.into_iter().map(str::to_owned).collect()
}

#[cfg(test)]
mod tests {
    use super::distinct_headers;
    use crate::protocol::Message;
    use crate::protocol::ProtocolReader;
    use crate::protocol::ServerOp;

    async fn message(headers: &str) -> Message {
        let data = format!("HMSG log.action 1 {0} {0}\r\n{headers}\r\n", headers.len());
        let ServerOp::Message(message) = ProtocolReader::new().next(&mut data.as_bytes()).await.unwrap() else {
            panic!("must be a message")
        };
        message
    }

    #[tokio::test]
    async fn distinct_headers_skip_messages_without_it() {
        let messages = [
            message("NATS/1.0\r\nref_id: 1\r\n\r\n").await,
            message("NATS/1.0\r\nclient: demo\r\n\r\n").await,
            message("NATS/1.0\r\nref_id: 2\r\n\r\n").await,
            message("NATS/1.0\r\nref_id: 1\r\n\r\n").await,
        ];
        let mut ref_ids = distinct_headers(&messages, "ref_id");
        ref_ids.sort_unstable();
        assert_eq!(ref_ids, ["1", "2"]);
        assert!(distinct_headers(&messages, "other").is_empty());
    }
}
