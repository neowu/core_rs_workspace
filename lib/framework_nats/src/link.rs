use std::future;
use std::pin::pin;

use framework::console;
use framework::exception;
use framework::exception::Exception;

use crate::client::Client;
use crate::connection::Connection;
use crate::protocol::Message;

/// A connection that belongs to one task. Any failure drops it, the next use opens another one, so what is still on
/// the way for the failed use never mixes with what follows.
pub(crate) struct Link {
    client: Client,
    role: String,
    connection: Option<Connection>,
}

impl Link {
    pub(crate) fn new(client: &Client, role: &str) -> Link {
        Link { client: client.clone(), role: role.to_owned(), connection: None }
    }

    pub(crate) async fn open(&mut self) -> Result<&mut Connection, Exception> {
        if self.connection.is_none() {
            let connection = self.client.connect(&self.role).await?;
            console!("nats connected, name={}, server={}", self.role, connection.server_name);
            self.connection = Some(connection);
        }
        Ok(self.connection.as_mut().expect("connection is open"))
    }

    // the open connection, none if it failed
    pub(crate) const fn current(&mut self) -> Option<&mut Connection> {
        self.connection.as_mut()
    }

    pub(crate) fn close(&mut self) {
        self.connection = None;
    }

    // for a call that fails as a whole: `put` returns the connection once it succeeded, on the way out by an error, a
    // timeout or a cancel it is dropped
    pub(crate) async fn take(&mut self) -> Result<Connection, Exception> {
        if self.connection.as_mut().is_some_and(Connection::is_closed) {
            self.connection = None;
        }
        self.open().await?;
        Ok(self.connection.take().expect("connection is open"))
    }

    pub(crate) fn put(&mut self, connection: Connection) {
        self.connection = Some(connection);
    }

    // pending without a connection, a failure is returned once; cancel safe
    pub(crate) async fn next(&mut self) -> Result<Message, Exception> {
        let Some(connection) = &mut self.connection else { return future::pending().await };
        let result = connection.next().await;
        if result.is_err() {
            self.connection = None;
        }
        result
    }

    // runs the future while no message is expected, answers the pings of the server meanwhile
    pub(crate) async fn idle<F: Future>(&mut self, future: F) -> F::Output {
        let mut future = pin!(future);
        loop {
            let error = tokio::select! {
                biased;
                output = &mut future => return output,
                result = self.next() => match result {
                    Ok(message) if message.status().is_some() => continue,
                    Ok(message) => exception!("unexpected message, subject={}", message.subject),
                    Err(err) => err,
                },
            };
            console!("WARN nats connection failed while idle, name={}, error={error}", self.role);
            self.close();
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
    use tokio::time::sleep;

    use super::Link;
    use crate::client::Client;

    const LOGIN: &[u8] = b"INFO {\"server_name\":\"test\",\"max_payload\":1024}\r\nPONG\r\n";

    async fn setup() -> (TcpListener, Link) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::new(&listener.local_addr().unwrap().to_string());
        (listener, Link::new(&client, "test"))
    }

    async fn accept(listener: &TcpListener) -> TcpStream {
        let (mut stream, _) = listener.accept().await.unwrap();
        stream.write_all(LOGIN).await.unwrap();
        stream
    }

    #[tokio::test]
    async fn take_replaces_closed_connection() {
        let (listener, mut link) = setup().await;
        let (result, stream) = join!(link.take(), accept(&listener));
        link.put(result.unwrap());
        drop(stream);
        // returns once the close arrived
        link.current().unwrap().next().await.unwrap_err();

        let (result, mut stream) = join!(link.take(), accept(&listener));
        let mut connection = result.unwrap();
        stream.write_all(b"PONG\r\n").await.unwrap();
        connection.flush().await.unwrap();
        assert!(link.current().is_none());
    }

    #[tokio::test]
    async fn idle_answers_pings() {
        let (listener, mut link) = setup().await;
        let (result, mut stream) = join!(link.open(), accept(&listener));
        result.unwrap();
        stream.write_all(b"PING\r\n").await.unwrap();
        link.idle(sleep(Duration::from_millis(50))).await;
        assert!(link.current().is_some());
        drop(link);

        let mut sent = String::new();
        stream.read_to_string(&mut sent).await.unwrap();
        assert!(sent.ends_with("PONG\r\n"));
    }

    #[tokio::test]
    async fn idle_drops_closed_connection() {
        let (listener, mut link) = setup().await;
        let (result, stream) = join!(link.open(), accept(&listener));
        result.unwrap();
        drop(stream);
        link.idle(sleep(Duration::from_millis(50))).await;
        assert!(link.current().is_none());
    }
}
