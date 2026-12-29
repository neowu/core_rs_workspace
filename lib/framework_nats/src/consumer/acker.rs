use std::time::Duration;

use framework::console;
use framework::exception;
use framework::exception::Exception;
use framework::log;
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tokio::time::sleep;
use tokio::time::timeout;

use crate::error_code::NATS_ACK_FAILED;
use crate::link::Link;

const MAX_ACKS: usize = 1000;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
// an ack that is lost has its message handled again after ack_wait, so it outlasts a restart of the server
const RETRY_TIMEOUT: Duration = Duration::from_secs(30);
const RETRY_INTERVAL: Duration = Duration::from_secs(1);

struct Ack {
    subjects: Vec<String>,
    payload: String,
    // the error if it failed
    result: oneshot::Sender<Option<String>>,
}

/// One task per consumer sends its acks, those that wait at the same time share one round trip. It ends once every
/// clone is dropped.
#[derive(Clone)]
pub(crate) struct Acker {
    sender: UnboundedSender<Ack>,
}

impl Acker {
    pub(crate) fn start(link: Link) -> Acker {
        let (sender, receiver) = mpsc::unbounded_channel();
        tokio::spawn(send_acks(link, receiver));
        Acker { sender }
    }

    // whatever the handler returned (at-most-once), returns once the server got the acks
    pub(crate) async fn ack(&self, subjects: Vec<String>) {
        if let Some(error) = self.send(subjects, "+ACK".to_owned()).await {
            log!(exception = exception!(code = NATS_ACK_FAILED, "failed to ack messages, error={error}"));
        }
    }

    // redelivered after the delay, at once if None
    pub(crate) async fn nak(&self, subjects: Vec<String>, delay: Option<Duration>) {
        let count = subjects.len();
        let payload =
            delay.map_or_else(|| "-NAK".to_owned(), |delay| format!(r#"-NAK {{"delay":{}}}"#, delay.as_nanos()));
        if let Some(error) = self.send(subjects, payload).await {
            console!("ERROR failed to nak messages, count={count}, error={error}");
        }
    }

    async fn send(&self, subjects: Vec<String>, payload: String) -> Option<String> {
        if subjects.is_empty() {
            return None;
        }
        let (result, received) = oneshot::channel();
        // the task runs as long as there is an acker
        let _ = self.sender.send(Ack { subjects, payload, result });
        received.await.unwrap_or_else(|_| Some("acker stopped".to_owned()))
    }
}

async fn send_acks(mut link: Link, mut receiver: UnboundedReceiver<Ack>) {
    let mut acks = Vec::new();
    while link.idle(receiver.recv_many(&mut acks, MAX_ACKS)).await > 0 {
        let error = send_with_retry(&mut link, &acks).await;
        for ack in acks.drain(..) {
            let _ = ack.result.send(error.clone());
        }
    }
}

// an ack belongs to the message, not to a connection, and the server ignores one it already has
async fn send_with_retry(link: &mut Link, acks: &[Ack]) -> Option<String> {
    let start = Instant::now();
    let mut retrying = false;
    loop {
        let error = send(link, acks).await.err()?;
        if start.elapsed() >= RETRY_TIMEOUT {
            return Some(error.to_string());
        }
        if !retrying {
            console!("WARN failed to send acks, retry, error={error}");
            retrying = true;
        }
        sleep(RETRY_INTERVAL).await;
    }
}

async fn send(link: &mut Link, acks: &[Ack]) -> Result<(), Exception> {
    let mut connection = link.take().await?;
    for ack in acks {
        for subject in &ack.subjects {
            connection.enqueue(subject, None, &[], ack.payload.as_bytes())?;
        }
    }
    timeout(REQUEST_TIMEOUT, connection.flush()).await??;
    link.put(connection);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::AsyncReadExt as _;
    use tokio::io::AsyncWriteExt as _;
    use tokio::join;
    use tokio::net::TcpListener;
    use tokio::net::TcpStream;

    use super::Acker;
    use crate::client::Client;
    use crate::link::Link;

    async fn accept(listener: &TcpListener, pongs: &str) -> TcpStream {
        let (mut stream, _) = listener.accept().await.unwrap();
        let login = format!("INFO {{\"server_name\":\"test\",\"max_payload\":1024}}\r\n{pongs}");
        stream.write_all(login.as_bytes()).await.unwrap();
        stream
    }

    #[tokio::test]
    async fn ack_is_sent_again_on_another_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let acker = Acker::start(Link::new(&Client::new(&listener.local_addr().unwrap().to_string()), "test"));
        let ((), mut stream) =
            join!(acker.nak(vec!["a".to_owned(), "b".to_owned()], Some(Duration::from_nanos(1))), async {
                // the login succeeds, the server is gone before it answers the acks
                drop(accept(&listener, "PONG\r\n").await);
                accept(&listener, "PONG\r\nPONG\r\n").await
            });
        drop(acker);

        let mut sent = String::new();
        stream.read_to_string(&mut sent).await.unwrap();
        assert!(
            sent.ends_with("PUB a 16\r\n-NAK {\"delay\":1}\r\nPUB b 16\r\n-NAK {\"delay\":1}\r\nPING\r\n"),
            "sent={sent}"
        );
    }
}
