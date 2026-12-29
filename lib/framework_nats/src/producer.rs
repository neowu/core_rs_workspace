use std::fmt::Debug;
use std::sync::Arc;

use framework::console;
use framework::exception;
use framework::exception::Exception;
use framework::json::to_json;
use framework::log;
use framework::log::id_generator;
use framework::stats;
use framework::time::DateTime;
use serde::Serialize;
use tokio::sync::Semaphore;
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedSender;

use crate::client::Client;
use crate::error_code::NATS_QUEUE_FULL;
use crate::link::Link;
use crate::producer::delivery::Outgoing;
use crate::producer::delivery::headers;
use crate::subject::Subject;

mod delivery;

pub use delivery::Delivery;

const MAX_QUEUED_BYTES: usize = 128 * 1024 * 1024;
// what a queued message takes next to its payload
const MESSAGE_OVERHEAD: usize = 256;

/// Queues messages, one task sends them in the background. Share one per app, by
/// `SystemNatsExt::start_nats_producer`, which also sends what is queued at shutdown.
pub struct Producer {
    client: Client,
    sender: UnboundedSender<Outgoing>,
    capacity: Arc<Semaphore>,
}

impl Producer {
    /// Nothing is sent until the `Delivery` runs, which `start_nats_producer` does for an app.
    // lint: expect(unused_pub) for tests, an app uses `start_nats_producer`
    pub fn new(client: Client) -> (Producer, Delivery) {
        console!("start nats producer, url={}", client.url());
        let (sender, receiver) = mpsc::unbounded_channel();
        let delivery = Delivery::new(Link::new(&client, "producer"), receiver);
        (Producer { client, sender, capacity: Arc::new(Semaphore::new(MAX_QUEUED_BYTES)) }, delivery)
    }

    /// Returns once the message is queued. Once sent it is retried for a minute, then printed as lost.
    /// An error here means it is not queued: too large, the queue is full, or the producer is stopped.
    pub fn send<T>(&self, subject: &Subject<T>, message: &T) -> Result<(), Exception>
    where
        T: Serialize + Debug,
    {
        let payload = to_json(message)?;
        log!("send, subject={}, payload={payload}", subject.name);
        let id = id_generator::next_id(DateTime::now().unix_timestamp_millis());
        let ref_id = log::current_action_id();
        self.client.check_size(&headers(&id, ref_id.as_ref()), payload.as_bytes())?;

        let size = payload.len();
        let permits = u32::try_from(size + MESSAGE_OVERHEAD)?;
        let queued = Arc::clone(&self.capacity).try_acquire_many_owned(permits).map_err(|_full| {
            exception!(code = NATS_QUEUE_FULL, "too many messages wait to be sent, subject={}", subject.name)
        })?;
        self.sender
            .send(Outgoing { subject: subject.name, id, ref_id, payload, _queued: queued })
            .map_err(|_stopped| exception!("producer is stopped, subject={}", subject.name))?;
        stats!(nats_write_messages = 1, nats_write_bytes = size);
        Ok(())
    }
}
