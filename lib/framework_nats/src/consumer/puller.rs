use std::time::Duration;

use framework::exception;
use framework::exception::Exception;
use tokio::time::Instant;
use tokio::time::timeout;
use tokio::time::timeout_at;

use crate::client::Client;
use crate::error_code::NATS_ERROR;
use crate::link::Link;
use crate::protocol::Message;

// status of the server for the end of a pull
const EXPIRED: u16 = 408;
const CONFLICT: u16 = 409;
const BATCH_COMPLETED: &str = "Batch Completed";
const MAX_BYTES_EXCEEDED: &str = "Message Size Exceeds MaxBytes";
// how many messages of the batch the server didn't deliver
const PENDING_MESSAGES: &str = "Nats-Pending-Messages";

// a batch is held in memory, and the server closes a connection once 64MB (its default) wait to be sent on it
const BATCH_MAX_BYTES: usize = 32 * 1024 * 1024;

// the server ends a pull at expires, a longer silence means it lost the pull, e.g. its leader is gone
const SERVER_TIMEOUT: Duration = Duration::from_secs(5);

/// Pulls finite batches of one durable, on a connection of its own.
pub(crate) struct Puller {
    subject: String,
    request: String,
    batch_max_messages: usize,
    batch_max_wait: Duration,
    link: Link,
    // of the current pull
    reply: String,
    remaining: usize,
    deadline: Instant,
}

impl Puller {
    pub(crate) fn new(
        client: &Client,
        stream: &'static str,
        durable: &'static str,
        batch_max_messages: usize,
        batch_max_wait: Duration,
    ) -> Puller {
        Puller {
            subject: format!("$JS.API.CONSUMER.MSG.NEXT.{stream}.{durable}"),
            request: format!(
                r#"{{"batch":{batch_max_messages},"max_bytes":{BATCH_MAX_BYTES},"expires":{}}}"#,
                batch_max_wait.as_nanos()
            ),
            batch_max_messages,
            batch_max_wait,
            link: Link::new(client, durable),
            reply: String::new(),
            remaining: 0,
            deadline: Instant::now(),
        }
    }

    // starts a batch, `next` reads it
    pub(crate) async fn pull(&mut self) -> Result<(), Exception> {
        let mut connection = self.link.take().await?;
        self.reply = connection.reply_subject();
        timeout(SERVER_TIMEOUT, connection.publish(&self.subject, Some(&self.reply), self.request.as_bytes()))
            .await??;
        self.link.put(connection);
        self.remaining = self.batch_max_messages;
        self.deadline = Instant::now() + self.batch_max_wait + SERVER_TIMEOUT;
        Ok(())
    }

    // cancel safe; none or an error is the end of the batch
    pub(crate) async fn next(&mut self) -> Result<Option<Message>, Exception> {
        let result = self.read().await;
        if result.is_err() {
            self.link.close();
        }
        result
    }

    async fn read(&mut self) -> Result<Option<Message>, Exception> {
        while self.remaining > 0 {
            let Ok(message) = timeout_at(self.deadline, self.link.next()).await else {
                return Err(exception!(code = NATS_ERROR, "server didn't end the pull"));
            };
            let message = message?;
            let Some((status, description)) = message.status() else {
                self.remaining -= 1;
                // a large batch on a slow network is not a silent server
                self.deadline = self.deadline.max(Instant::now() + SERVER_TIMEOUT);
                return Ok(Some(message));
            };
            // of the pull before, the server also tells the end of one that got all its messages
            if message.subject != self.reply {
                continue;
            }
            let pending = message.header(PENDING_MESSAGES).and_then(|count| count.parse().ok()).unwrap_or(0);
            match (status, description) {
                // the first message is over the limit, it would never fit
                (CONFLICT, MAX_BYTES_EXCEEDED) if pending >= self.batch_max_messages => {}
                // with replicas the status overtakes the messages, what the server delivered is still read
                (EXPIRED, _) | (CONFLICT, BATCH_COMPLETED | MAX_BYTES_EXCEEDED) => {
                    self.remaining = self.remaining.saturating_sub(pending);
                    continue;
                }
                // e.g. the consumer is deleted, or its leader changed
                _ => {}
            }
            return Err(exception!(code = NATS_ERROR, "pull failed, status={status}, description={description}"));
        }
        Ok(None)
    }

    // a whole batch; what is read before an error has to be handled too
    pub(crate) async fn pull_into(&mut self, messages: &mut Vec<Message>) -> Result<(), Exception> {
        self.pull().await?;
        while let Some(message) = self.next().await? {
            messages.push(message);
        }
        Ok(())
    }

    // runs the future between two batches
    pub(crate) async fn keep_alive<F: Future>(&mut self, future: F) -> F::Output {
        self.link.idle(future).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::AsyncWriteExt as _;
    use tokio::join;
    use tokio::net::TcpListener;
    use tokio::net::TcpStream;
    use tokio::time::Instant;

    use super::Puller;
    use crate::client::Client;

    // a server that says what the test writes
    async fn setup(batch_max_messages: usize) -> (TcpListener, Puller) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::new(&listener.local_addr().unwrap().to_string());
        (listener, Puller::new(&client, "stream", "durable", batch_max_messages, Duration::from_secs(1)))
    }

    async fn accept(listener: &TcpListener) -> TcpStream {
        let (mut stream, _) = listener.accept().await.unwrap();
        let login = b"INFO {\"server_name\":\"test\",\"max_payload\":1024}\r\nPONG\r\n";
        stream.write_all(login).await.unwrap();
        stream
    }

    #[tokio::test]
    async fn pull_without_end_drops_connection() {
        let (listener, mut puller) = setup(1).await;
        let (result, mut silent) = join!(puller.pull(), accept(&listener));
        result.unwrap();
        puller.deadline = Instant::now();
        puller.next().await.unwrap_err();
        // closed by the client, the write may fail
        let _ = silent.write_all(b"MSG a 1 ack 4\r\nlate\r\n").await;

        let (result, mut stream) = join!(puller.pull(), accept(&listener));
        result.unwrap();
        stream.write_all(b"MSG a 1 ack 4\r\nnext\r\n").await.unwrap();
        assert_eq!(puller.next().await.unwrap().unwrap().payload, "next");
        assert!(puller.next().await.unwrap().is_none());
    }

    fn status(reply: &str, status: &str, pending: usize) -> String {
        let headers = format!("NATS/1.0 {status}\r\nNats-Pending-Messages: {pending}\r\n\r\n");
        format!("HMSG {reply} 1 {0} {0}\r\n{headers}\r\n", headers.len())
    }

    #[tokio::test]
    async fn max_bytes_ends_batch() {
        let (listener, mut puller) = setup(2).await;
        let (result, mut stream) = join!(puller.pull(), accept(&listener));
        result.unwrap();
        let batch =
            format!("MSG a 1 ack 2\r\n{{}}\r\n{}", status(&puller.reply, "409 Message Size Exceeds MaxBytes", 1));
        stream.write_all(batch.as_bytes()).await.unwrap();
        assert!(puller.next().await.unwrap().is_some());
        assert!(puller.next().await.unwrap().is_none());

        // not even one message fits, another pull would end the same
        puller.pull().await.unwrap();
        let end = status(&puller.reply, "409 Message Size Exceeds MaxBytes", 2);
        stream.write_all(end.as_bytes()).await.unwrap();
        assert!(puller.next().await.unwrap_err().message.contains("409"));
    }

    #[tokio::test]
    async fn status_overtakes_messages() {
        let (listener, mut puller) = setup(2).await;
        let (result, mut stream) = join!(puller.pull(), accept(&listener));
        result.unwrap();
        let message = "MSG a 1 ack 2\r\n{}\r\n";
        let batch = format!("{}{message}{message}", status(&puller.reply, "409 Batch Completed", 0));
        stream.write_all(batch.as_bytes()).await.unwrap();
        assert!(puller.next().await.unwrap().is_some());
        assert!(puller.next().await.unwrap().is_some());
        assert!(puller.next().await.unwrap().is_none());

        puller.pull().await.unwrap();
        let batch = format!("{}{message}", status(&puller.reply, "408 Request Timeout", 1));
        stream.write_all(batch.as_bytes()).await.unwrap();
        assert!(puller.next().await.unwrap().is_some());
        assert!(puller.next().await.unwrap().is_none());
    }
}
