use std::any::type_name;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use framework::api::ApiDefinition;
use framework::api::ApiType;
use framework::api::TypeRefFn;
use framework::console;
use framework::context;
use framework::handler::Handler;
use framework::log;
use framework::metrics::Counter;
use framework::metrics::Metrics;
use framework::stats;
use framework::task::TaskExecutor;
use framework::validate::Validator;
use serde::de::DeserializeOwned;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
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

type SubjectHandler<S> = Box<dyn Fn(&TaskExecutor, &Acker, Arc<S>, Message, OwnedSemaphorePermit) + Send + Sync>;
type Queued<'a, S> = (&'a SubjectHandler<S>, Message);

// one durable pull consumer over a stream that may carry several subject types, each with its own handler;
// messages are pulled in batches and processed in their own task (bounded by a semaphore) that acks itself
pub struct Consumer<S> {
    client: Client,
    stream: &'static str,
    durable: &'static str,
    handlers: HashMap<&'static str, SubjectHandler<S>>,
    types: Vec<(&'static str, TypeRefFn)>,
    config: ConsumerConfig,
    counter: Arc<Counter>,
}

impl<S> Consumer<S>
where
    S: Send + Sync + 'static,
{
    // lint: expect(unused_pub) api for other workspaces
    pub fn new(client: Client, stream: &'static str, durable: &'static str, config: ConsumerConfig) -> Consumer<S> {
        Consumer {
            client,
            stream,
            durable,
            handlers: HashMap::new(),
            types: Vec::new(),
            config,
            counter: Arc::default(),
        }
    }

    /// Registers an `async fn(&S, M) -> Result<(), Exception>` handler.
    // lint: expect(unused_pub) api for other workspaces
    pub fn add_handler<H, M>(&mut self, subject: &Subject<M>, handler: H)
    where
        H: for<'a> Handler<'a, S, M> + Copy,
        M: ApiType + DeserializeOwned + Validator + Send + 'static,
    {
        self.types.push((subject.name, M::type_ref));
        let counter = Arc::clone(&self.counter);
        let name = subject.name;
        let wrapper: SubjectHandler<S> = Box::new(move |executor, acker, state, message, permit| {
            let task = handle_message(acker.clone(), handler, state, message, Arc::clone(&counter));
            // never rejected: the executor is shut down after dispatching ends
            let _ = executor.spawn(name, async move {
                let _permit = permit; // held until the handler (and its ack) completes
                task.await;
            });
        });
        self.handlers.insert(name, wrapper);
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
    pub async fn start(self, state: Arc<S>, shutdown_signal: CancellationToken) {
        let Consumer { client, stream, durable, handlers, config, .. } = self;
        let subjects: Vec<&'static str> = handlers.keys().copied().collect();
        console!("start nats consumer, url={}, stream={stream}, name={durable}, subjects={subjects:?}", client.url());

        create_consumer(&client, stream, durable, &subjects, true, &shutdown_signal).await;

        let mut puller = Puller::new(&client, stream, durable, config.batch_max_messages, config.batch_max_wait);
        let semaphore = Arc::new(Semaphore::new(config.max_concurrency));
        let executor = TaskExecutor::default();
        let acker = Acker::start(Link::new(&client, &format!("{durable}:ack")));
        let dispatch =
            |(handler, message): Queued<'_, S>, permit| handler(&executor, &acker, Arc::clone(&state), message, permit);

        // a batch is read to its end without waiting on permits, queueing what no permit is free for, and what is
        // left queued at shutdown is nak'd: no pulled message is stranded, see spec/nats.md
        let mut queue: VecDeque<Queued<'_, S>> = VecDeque::new();
        while !shutdown_signal.is_cancelled() {
            let result = puller.pull().await;
            let mut pulling = result.is_ok();
            let mut error = result.err();
            while pulling {
                tokio::select! {
                    message = puller.next() => match message {
                        Ok(Some(message)) => {
                            if let Some(handler) = handlers.get(message.subject.as_str()) {
                                queue.push_back((handler, message));
                            } else {
                                console!("WARN no handler registered, subject={}", message.subject);
                                // must not delay reading
                                let acker = acker.clone();
                                let nak = async move {
                                    acker.nak(vec![message.into_ack_subject()], Some(Duration::from_mins(1))).await;
                                };
                                let _ = executor.spawn("nak", nak);
                            }
                        }
                        Ok(None) => pulling = false,
                        Err(e) => {
                            error = Some(e);
                            pulling = false;
                        }
                    },
                    // dispatch while reading: on a quiet stream a batch only ends at expires, so waiting for its
                    // end would delay every message by up to batch_max_wait
                    permit = Arc::clone(&semaphore).acquire_owned(), if !queue.is_empty() => {
                        let queued = queue.pop_front().expect("queue is not empty");
                        dispatch(queued, permit.expect("semaphore should not close"));
                    }
                }
            }

            while !queue.is_empty() {
                let permit = shutdown_signal.run_until_cancelled(Arc::clone(&semaphore).acquire_owned());
                let Some(permit) = puller.keep_alive(permit).await else { break };
                let queued = queue.pop_front().expect("queue is not empty");
                dispatch(queued, permit.expect("semaphore should not close"));
            }

            if let Some(e) = error {
                console!("ERROR failed to pull messages, name={durable}, error={e}");
                shutdown_signal.run_until_cancelled(sleep(RETRY_INTERVAL)).await;
            }
        }

        // graceful shutdown: what is not dispatched is nak'd for immediate redelivery, in-flight handlers are
        // waited for, and those over the timeout are abandoned (redelivered after ack_wait)
        let queued: Vec<String> = queue.into_iter().map(|(_, message)| message.into_ack_subject()).collect();
        let ((), abandoned) = tokio::join!(acker.nak(queued, None), executor.shutdown(Duration::from_secs(30)));
        if let Some(abandoned) = abandoned {
            console!("WARN message still running after shutdown timeout, abandoned, messages={abandoned:?}");
        }

        console!("nats consumer stopped, stream={stream}, name={durable}, subjects={subjects:?}");
    }
}

async fn handle_message<H, S, M>(acker: Acker, handler: H, state: Arc<S>, message: Message, counter: Arc<Counter>)
where
    H: for<'a> Handler<'a, S, M>,
    M: DeserializeOwned + Validator,
{
    let ref_id = message.header(REF_ID).map(|id| vec![id.to_owned()]);
    let _result = log::action("message", ref_id, async move {
        let _counter = counter.increase();
        context!(subject = &message.subject, fn = type_name::<H>());
        let payload = String::from_utf8_lossy(&message.payload);
        log!("[message] payload={payload}");
        check_lag(&message);
        if let Some(client) = message.header(CLIENT) {
            context!(client = client);
        }
        stats!(nats_read_messages = 1, nats_read_bytes = message.payload.len());
        let decoded = decode::<M>(&payload);
        drop(payload);
        // the handler can be slow, don't hold the raw payload next to the decoded one
        let ack_subject = message.into_ack_subject();
        let result = match decoded {
            Ok(message) => handler.handle(&state, message).await,
            Err(e) => Err(e),
        };
        acker.ack(vec![ack_subject]).await;
        result
    })
    .await;
}
