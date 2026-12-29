use std::collections::BTreeMap;
use std::time::Duration;

use framework::console;
use framework::exception;
use framework::exception::Exception;
use framework::log::id_generator::Id;
use framework::system;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::Instant;
use tokio::time::MissedTickBehavior;
use tokio::time::interval;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::connection::Connection;
use crate::error_code::NATS_ERROR;
use crate::header::CLIENT;
use crate::header::MESSAGE_ID;
use crate::header::REF_ID;
use crate::jetstream::check_publish_ack;
use crate::link::Link;
use crate::protocol::Message;

// a server drops messages once too many wait for one stream (10k by default), of all producers
const MAX_UNACKED: usize = 1000;
// since the first send, below the duplicate window of a stream (2 min by default): sent again within it, a message
// is stored once
const DELIVERY_TIMEOUT: Duration = Duration::from_mins(1);
const ACK_TIMEOUT: Duration = Duration::from_secs(5);
const RETRY_INTERVAL: Duration = Duration::from_secs(1);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) struct Outgoing {
    pub(super) subject: &'static str,
    pub(super) id: Id,
    pub(super) ref_id: Option<Id>,
    pub(super) payload: String,
    // releases its share of the queue when dropped
    pub(super) _queued: OwnedSemaphorePermit,
}

struct Unacked {
    message: Outgoing,
    // none if it has to be sent (again), at the next tick
    sent: Option<Instant>,
    // none until it is sent for the first time, it can't be stored twice and waits for the server
    expires: Option<Instant>,
}

/// Sends what a `Producer` queues, without waiting for the ack of the message before, over one connection.
pub struct Delivery {
    receiver: UnboundedReceiver<Outgoing>,
    // only opened by a tick, which paces the attempts
    link: Link,
    // by the number of its reply subject, in the order of `send`
    unacked: BTreeMap<u64, Unacked>,
    next_reply: u64,
    // the reason messages are waiting, for the log once they are given up
    error: Option<Exception>,
}

impl Delivery {
    pub(super) const fn new(link: Link, receiver: UnboundedReceiver<Outgoing>) -> Delivery {
        Delivery { receiver, link, unacked: BTreeMap::new(), next_reply: 0, error: None }
    }

    /// Ends once the queued messages are sent, or given up 10s after `stop`.
    // lint: expect(unused_pub) for tests, an app uses `start_nats_producer`
    pub async fn start(mut self, stop: CancellationToken) {
        if stop.run_until_cancelled(self.run()).await.is_none() {
            self.receiver.close();
            if timeout(SHUTDOWN_TIMEOUT, self.run()).await.is_err() {
                self.give_up(true);
            }
        }
        console!("nats producer stopped");
    }

    // until the queue is closed and empty; cancel safe, what is not acked stays for the next run
    async fn run(&mut self) {
        let mut batch = Vec::new();
        let mut closed = false;
        // a tick that is due while nothing waits fires with the next message, so an idle producer connects at once
        let mut timer = interval(RETRY_INTERVAL);
        timer.set_missed_tick_behavior(MissedTickBehavior::Delay);

        while !closed || !self.unacked.is_empty() {
            let room = MAX_UNACKED.saturating_sub(self.unacked.len());
            tokio::select! {
                count = self.receiver.recv_many(&mut batch, room), if !closed && room > 0 => {
                    closed = count == 0;
                    for message in batch.drain(..) {
                        self.add(message);
                    }
                }
                result = self.link.next() => match result {
                    Ok(message) => self.handle_ack(&message),
                    Err(err) => self.disconnect(err),
                },
                _ = timer.tick(), if !self.unacked.is_empty() => {
                    self.give_up(false);
                    self.retry().await;
                }
            }
        }
    }

    fn add(&mut self, message: Outgoing) {
        self.next_reply += 1;
        let mut unacked = Unacked { message, sent: None, expires: None };
        if let Some(connection) = self.link.current() {
            send(connection, self.next_reply, &mut unacked, &mut self.error);
        }
        self.unacked.insert(self.next_reply, unacked);
    }

    fn handle_ack(&mut self, ack: &Message) {
        let Some(reply) = ack.subject.rsplit('.').next().and_then(|reply| reply.parse().ok()) else { return };
        // already acked if it was sent twice
        let Some(unacked) = self.unacked.get_mut(&reply) else { return };
        let subject = unacked.message.subject;
        let result = match ack.status() {
            None => check_publish_ack(subject, &ack.payload),
            // no such stream, or it has no leader
            Some((status, _)) => Err(exception!(code = NATS_ERROR, "no stream, subject={subject}, status={status}")),
        };
        match result {
            Ok(()) => {
                self.unacked.remove(&reply);
            }
            Err(err) => {
                unacked.sent = None;
                self.error = Some(err);
            }
        }
    }

    // whether the stream stored what is not acked is not known, all of it is sent again
    fn disconnect(&mut self, err: Exception) {
        console!("WARN nats producer connection failed, unacked={}, error={err}", self.unacked.len());
        self.link.close();
        self.error = Some(err);
        for unacked in self.unacked.values_mut() {
            unacked.sent = None;
        }
    }

    async fn retry(&mut self) {
        if self.unacked.is_empty() {
            return;
        }
        // the server is silent, another one may answer
        if self.unacked.values().any(|unacked| unacked.sent.is_some_and(|sent| sent.elapsed() > ACK_TIMEOUT)) {
            self.disconnect(exception!(code = NATS_ERROR, "no ack in {ACK_TIMEOUT:?}"));
        }
        let connection = match self.link.open().await {
            Ok(connection) => connection,
            Err(err) => {
                // a connection that fails later is reported by `disconnect`
                if self.error.is_none() {
                    console!("WARN nats producer failed to connect, retry, error={err}");
                }
                self.error = Some(err);
                return;
            }
        };
        for (reply, unacked) in &mut self.unacked {
            if unacked.sent.is_none() {
                send(connection, *reply, unacked, &mut self.error);
            }
        }
    }

    fn give_up(&mut self, stopping: bool) {
        let now = Instant::now();
        let mut lost: Vec<Outgoing> = self
            .unacked
            .extract_if(.., |_, unacked| stopping || unacked.expires.is_some_and(|expires| now >= expires))
            .map(|(_, unacked)| unacked.message)
            .collect();
        while stopping && let Ok(message) = self.receiver.try_recv() {
            lost.push(message);
        }
        if !lost.is_empty() {
            print_lost(&lost, self.error.as_ref());
        }
    }
}

fn send(connection: &mut Connection, reply: u64, unacked: &mut Unacked, error: &mut Option<Exception>) {
    let now = Instant::now();
    unacked.expires.get_or_insert(now + DELIVERY_TIMEOUT);
    let message = &unacked.message;
    let headers = headers(&message.id, message.ref_id.as_ref());
    match connection.enqueue(message.subject, Some(reply), &headers, message.payload.as_bytes()) {
        Ok(()) => unacked.sent = Some(now),
        Err(err) => *error = Some(err),
    }
}

pub(super) fn headers<'a>(id: &'a Id, ref_id: Option<&'a Id>) -> Vec<(&'static str, &'a str)> {
    let mut headers = vec![(MESSAGE_ID, id.as_str())];
    if let Some(app) = system::app() {
        headers.push((CLIENT, app));
    }
    if let Some(ref_id) = ref_id {
        headers.push((REF_ID, ref_id.as_str()));
    }
    headers
}

// with the payload, to send it again by hand
fn print_lost(messages: &[Outgoing], error: Option<&Exception>) {
    let error = error.map_or_else(String::new, Exception::to_string);
    console!("ERROR failed to send messages, count={}, error={error}", messages.len());
    for Outgoing { subject, id, ref_id, payload, .. } in messages {
        let ref_id = ref_id.as_ref().map_or("", Id::as_str);
        console!("ERROR lost message, subject={subject}, id={id}, ref_id={ref_id}, payload={payload}");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use framework::exception;
    use framework::log::id_generator;
    use tokio::io::AsyncWriteExt as _;
    use tokio::join;
    use tokio::net::TcpListener;
    use tokio::sync::Semaphore;
    use tokio::sync::mpsc;
    use tokio::time::Instant;
    use tokio_util::sync::CancellationToken;

    use super::Delivery;
    use super::Outgoing;
    use super::SHUTDOWN_TIMEOUT;
    use crate::client::Client;
    use crate::link::Link;

    fn message(payload: &str) -> Outgoing {
        let queued = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        Outgoing {
            subject: "a",
            id: id_generator::next_id(0),
            ref_id: None,
            payload: payload.to_owned(),
            _queued: queued,
        }
    }

    #[tokio::test]
    async fn only_a_sent_message_expires() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::new(&listener.local_addr().unwrap().to_string());
        let (_sender, receiver) = mpsc::unbounded_channel();
        let mut delivery = Delivery::new(Link::new(&client, "test"), receiver);
        delivery.add(message("sent"));
        delivery.add(message("waiting"));
        assert!(delivery.unacked.values().all(|unacked| unacked.expires.is_none()));
        delivery.unacked.get_mut(&1).unwrap().expires = Some(Instant::now());

        delivery.give_up(false);
        assert_eq!(delivery.unacked.keys().copied().collect::<Vec<_>>(), [2]);

        let ((), _stream) = join!(delivery.retry(), async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let login = b"INFO {\"server_name\":\"test\",\"max_payload\":1024}\r\nPONG\r\n";
            stream.write_all(login).await.unwrap();
            stream
        });
        let expires = delivery.unacked[&2].expires.unwrap();
        // sent again on another connection, it still expires a minute after the first time
        delivery.disconnect(exception!("test"));
        let ((), _stream) = join!(delivery.retry(), async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let login = b"INFO {\"server_name\":\"test\",\"max_payload\":1024}\r\nPONG\r\n";
            stream.write_all(login).await.unwrap();
            stream
        });
        assert!(delivery.unacked[&2].sent.is_some());
        assert_eq!(delivery.unacked[&2].expires, Some(expires));
    }

    #[tokio::test]
    async fn stopping_gives_up_what_waits() {
        let (sender, receiver) = mpsc::unbounded_channel();
        let mut delivery = Delivery::new(Link::new(&Client::new("127.0.0.1"), "test"), receiver);
        delivery.add(message("unacked"));
        sender.send(message("queued")).ok().unwrap();

        delivery.give_up(true);
        assert!(delivery.unacked.is_empty());
        assert!(delivery.receiver.is_empty());
    }

    // takes the 10s of the shutdown timeout
    #[tokio::test]
    async fn stopping_does_not_wait_for_silent_servers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = Client::new(&format!("{address},{address},{address}"));
        let (sender, receiver) = mpsc::unbounded_channel();
        sender.send(message("lost")).ok().unwrap();
        let stop = CancellationToken::new();
        let delivery = tokio::spawn(Delivery::new(Link::new(&client, "test"), receiver).start(stop.clone()));

        // connected, and never gets the info of the server
        let _silent = listener.accept().await.unwrap();
        let start = Instant::now();
        stop.cancel();
        delivery.await.unwrap();
        assert!(start.elapsed() < SHUTDOWN_TIMEOUT + Duration::from_secs(1), "elapsed={:?}", start.elapsed());
        sender.send(message("rejected")).err().unwrap();
    }
}
