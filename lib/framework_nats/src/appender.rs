use std::collections::VecDeque;
use std::fmt::Debug;
use std::time::Duration;

use framework::appender::ActionMessage;
use framework::appender::Appender;
use framework::appender::ConsoleAppender;
use framework::appender::MetricsMessage;
use framework::console;
use framework::exception;
use framework::exception::Exception;
use framework::exception::Severity;
use framework::json::to_json;
use framework::system;
use serde::Serialize;
use tokio::time::Instant;
use tokio::time::sleep;
use tokio::time::timeout;

use crate::client::Client;
use crate::error_code::NATS_MESSAGE_TOO_LARGE;
use crate::link::Link;
use crate::subject::Subject;

pub const ACTION_SUBJECT: Subject<ActionMessage> = Subject::new("log.action");
pub const METRICS_SUBJECT: Subject<MetricsMessage> = Subject::new("log.metrics");

const MAX_QUEUED_BYTES: usize = 64 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_INTERVAL: Duration = Duration::from_secs(1);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

pub struct NatsAppender {
    // all messages are sent on its connection, so `flush` covers them
    link: Link,
    // what waits for the server, empty unless it is down
    queue: VecDeque<(&'static str, String)>,
    queued_bytes: usize,
    // set while the server is down
    retry_at: Option<Instant>,
}

impl NatsAppender {
    /// Connects with the first message, what is logged before the server is up waits in the queue.
    pub fn new(url: &str) -> NatsAppender {
        console!("start nats log appender, url={url}");

        assert!(system::app().is_some(), "system must be created before the appender");
        NatsAppender::with_link(Link::new(&Client::new(url), "log_appender"))
    }

    const fn with_link(link: Link) -> NatsAppender {
        NatsAppender { link, queue: VecDeque::new(), queued_bytes: 0, retry_at: None }
    }

    // there is always a next message to retry with, metrics come every 5s
    async fn publish<T: Serialize + Debug>(&mut self, subject: &Subject<T>, message: &T) {
        self.enqueue(subject.name, to_json(message).expect("log message must be serializable"));
        if self.retry_at.is_none_or(|retry_at| Instant::now() >= retry_at) {
            self.send_queued().await;
        }
    }

    fn enqueue(&mut self, subject: &'static str, payload: String) {
        if self.queued_bytes + payload.len() > MAX_QUEUED_BYTES {
            print_lost(subject, &payload, "queue is full");
            return;
        }
        self.queued_bytes += payload.len();
        self.queue.push_back((subject, payload));
    }

    async fn send_queued(&mut self) {
        while let Some((subject, payload)) = self.queue.front() {
            match send(&mut self.link, subject, payload.as_bytes()).await {
                Ok(()) => {}
                Err(error) if error.code == Some(NATS_MESSAGE_TOO_LARGE) => {
                    print_lost(subject, payload, &error.message);
                }
                Err(error) => {
                    if self.retry_at.replace(Instant::now() + RETRY_INTERVAL).is_none() {
                        console!("WARN failed to publish log message, retry, subject={subject}, error={error}");
                    }
                    return;
                }
            }
            self.queued_bytes -= payload.len();
            self.queue.pop_front();
        }
        self.retry_at = None;
    }

    async fn drain(&mut self) -> Result<(), Exception> {
        self.send_queued().await;
        while !self.queue.is_empty() {
            sleep(RETRY_INTERVAL).await;
            self.send_queued().await;
        }
        let Some(connection) = self.link.current() else { return Ok(()) };
        connection.flush().await
    }
}

fn print_lost(subject: &str, payload: &str, error: &str) {
    console!("ERROR lost log message, subject={subject}, error={error}, payload={payload}");
}

// sent without waiting for the server, `flush` tells whether it got the message
async fn send(link: &mut Link, subject: &str, payload: &[u8]) -> Result<(), Exception> {
    let mut connection = link.take().await?;
    timeout(REQUEST_TIMEOUT, async {
        connection.answer_pings()?;
        connection.publish(subject, None, payload).await
    })
    .await??;
    link.put(connection);
    Ok(())
}

impl Appender for NatsAppender {
    async fn append_action(&mut self, action: ActionMessage) {
        self.publish(&ACTION_SUBJECT, &action).await;

        if action.severity == Severity::Error {
            ConsoleAppender.append_action(action).await;
        }
    }

    async fn append_metrics(&mut self, metrics: MetricsMessage) {
        self.publish(&METRICS_SUBJECT, &metrics).await;

        if metrics.severity == Severity::Error {
            ConsoleAppender.append_metrics(metrics).await;
        }
    }

    // publish doesn't wait for the server, the last messages may still be on the way
    async fn flush(&mut self) {
        let result =
            timeout(SHUTDOWN_TIMEOUT, self.drain()).await.unwrap_or_else(|_elapsed| Err(exception!("timed out")));
        if let Err(error) = result {
            console!("ERROR failed to flush log messages, the last ones sent may be lost, error={error}");
            for (subject, payload) in &self.queue {
                print_lost(subject, payload, "not sent before shutdown");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::AsyncReadExt as _;
    use tokio::io::AsyncWriteExt as _;
    use tokio::join;
    use tokio::net::TcpListener;
    use tokio::net::TcpStream;
    use tokio::time::timeout;

    use super::MAX_QUEUED_BYTES;
    use super::NatsAppender;
    use crate::client::Client;
    use crate::link::Link;
    use crate::subject::Subject;

    const SUBJECT: Subject<String> = Subject::new("test");

    fn appender(url: &str) -> NatsAppender {
        NatsAppender::with_link(Link::new(&Client::new(url), "test"))
    }

    async fn accept(listener: &TcpListener) -> TcpStream {
        let (mut stream, _) = listener.accept().await.unwrap();
        let login = b"INFO {\"server_name\":\"test\",\"max_payload\":1024}\r\nPONG\r\n";
        stream.write_all(login).await.unwrap();
        stream
    }

    #[tokio::test]
    async fn messages_wait_for_the_server() {
        let address = TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let mut appender = appender(&address.to_string());
        appender.publish(&SUBJECT, &"first".to_owned()).await;
        let retry_at = appender.retry_at.unwrap();
        // no attempt before that, so a message doesn't wait for it
        appender.publish(&SUBJECT, &"second".to_owned()).await;
        assert_eq!(appender.retry_at, Some(retry_at));
        assert_eq!(appender.queue.len(), 2);

        let listener = TcpListener::bind(address).await.unwrap();
        let (result, sent) = join!(timeout(Duration::from_secs(5), appender.drain()), async {
            let mut stream = accept(&listener).await;
            let mut sent = Vec::new();
            // the ping of the flush, a pong before it is taken by the next publish
            while !sent.ends_with(b"\"second\"\r\nPING\r\n") {
                assert!(stream.read_buf(&mut sent).await.unwrap() > 0, "connection closed");
            }
            stream.write_all(b"PONG\r\n").await.unwrap();
            String::from_utf8(sent).unwrap()
        });
        result.unwrap().unwrap();
        assert!(appender.queue.is_empty());
        assert_eq!(appender.queued_bytes, 0);
        assert!(appender.retry_at.is_none());
        assert!(sent.find("first").unwrap() < sent.find("second").unwrap());
    }

    #[tokio::test]
    async fn full_queue_loses_the_next_message() {
        let mut appender = appender("127.0.0.1");
        appender.enqueue("test", "x".repeat(MAX_QUEUED_BYTES));
        appender.enqueue("test", "lost".to_owned());

        assert_eq!(appender.queue.len(), 1);
        assert_eq!(appender.queued_bytes, MAX_QUEUED_BYTES);
    }

    #[tokio::test]
    async fn publish_replaces_broken_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut appender = appender(&listener.local_addr().unwrap().to_string());
        let (first, second) = ("first".to_owned(), "second".to_owned());

        let ((), mut closed) = join!(appender.publish(&SUBJECT, &first), accept(&listener));
        // dropped with unread data it is a reset, which the next publish may only notice by a failed write
        closed.shutdown().await.unwrap();
        // the flush finds the connection closed, it must not open another one, which didn't carry the message
        appender.link.current().unwrap().flush().await.unwrap_err();

        let connect = async { join!(appender.publish(&SUBJECT, &second), accept(&listener)) };
        let ((), mut stream) = timeout(Duration::from_secs(5), connect).await.unwrap();
        stream.write_all(b"PONG\r\n").await.unwrap();
        appender.drain().await.unwrap();
        drop(appender);

        let mut sent = String::new();
        stream.read_to_string(&mut sent).await.unwrap();
        assert!(sent.contains("second"));
        assert!(!sent.contains("first"));
    }
}
