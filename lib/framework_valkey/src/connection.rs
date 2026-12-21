use std::io;
use std::io::ErrorKind;
use std::time::Duration;

use framework::exception;
use framework::exception::Exception;
use framework::pool::ResourceManager;
use socket2::SockRef;
use socket2::TcpKeepalive;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::error_code::VALKEY_ERROR;
use crate::resp;
use crate::resp::Value;

pub(crate) struct Connection {
    stream: TcpStream,
    read_buf: Vec<u8>,
    write_buf: Vec<u8>,
    timeout: Duration,
    // set until the reply is fully read, the connection is discarded at release instead of returned to the pool
    broken: bool,
    url: &'static str,
}

impl Connection {
    pub(crate) async fn execute(&mut self, args: &[&[u8]]) -> Result<Value, Exception> {
        // stays broken on io error, timeout, or when this future is dropped by caller (e.g. outer timeout or
        // select!), the reply is still on the way and would be read as the reply of the next command
        self.broken = true;
        let value = match timeout(self.timeout, self.round_trip(args)).await {
            Ok(result) => result?,
            Err(_elapsed) => return Err(exception!(code = VALKEY_ERROR, "command timed out, url={}", self.url)),
        };
        self.broken = false;

        // an error reply leaves the connection in sync, it is reused
        if let Value::Error(error) = value {
            return Err(exception!(code = VALKEY_ERROR, "failed to call valkey, url={}, error={error}", self.url));
        }
        Ok(value)
    }

    async fn round_trip(&mut self, args: &[&[u8]]) -> Result<Value, Exception> {
        self.write_buf.clear();
        resp::encode(&mut self.write_buf, args);
        self.stream.write_all(&self.write_buf).await.map_err(|err| self.io_error(err))?;

        self.read_buf.clear();
        loop {
            // read_buf only fills the spare capacity
            self.read_buf.reserve(4096);
            let read = self.stream.read_buf(&mut self.read_buf).await.map_err(|err| self.io_error(err))?;
            if read == 0 {
                return Err(exception!(code = VALKEY_ERROR, "connection closed by server, url={}", self.url));
            }
            // a partial reply is parsed again from the start after the next read, replies are small
            if let Some((value, len)) = resp::parse(&self.read_buf)? {
                if len != self.read_buf.len() {
                    return Err(exception!(code = VALKEY_ERROR, "unexpected data after reply, url={}", self.url));
                }
                return Ok(value);
            }
        }
    }

    #[track_caller]
    fn io_error(&self, err: io::Error) -> Exception {
        exception!(code = VALKEY_ERROR, source = err, "failed to call valkey, url={}", self.url)
    }
}

pub(crate) struct ConnectionManager {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) client: &'static str,
    pub(crate) timeout: Duration,
    pub(crate) url: &'static str,
}

impl ResourceManager for ConnectionManager {
    type Target = Connection;

    async fn create(&self) -> Result<Connection, Exception> {
        // the url is added by Valkey::checkout, create only runs within it
        let stream = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map_err(|err| exception!(code = VALKEY_ERROR, source = err, "failed to connect to valkey"))?;
        stream.set_nodelay(true)?;
        // same as framework_postgres: a silent peer closes the socket in about 30s, idle or with unacked data
        let socket = SockRef::from(&stream);
        socket.set_tcp_keepalive(
            &TcpKeepalive::new()
                .with_time(Duration::from_secs(25))
                .with_interval(Duration::from_secs(2))
                .with_retries(3),
        )?;
        #[cfg(target_os = "linux")]
        socket.set_tcp_user_timeout(Some(Duration::from_secs(30)))?;

        let mut connection = Connection {
            stream,
            read_buf: Vec::new(),
            write_buf: Vec::new(),
            timeout: self.timeout,
            broken: false,
            url: self.url,
        };

        let mut hello: Vec<&[u8]> = Vec::from([b"HELLO".as_slice(), b"3"]);
        if !self.password.is_empty() {
            hello.extend([b"AUTH", self.user.as_bytes(), self.password.as_bytes()]);
        }
        if !self.client.is_empty() {
            hello.extend([b"SETNAME", self.client.as_bytes()]);
        }
        connection.execute(&hello).await?;

        Ok(connection)
    }

    fn is_closed(item: &Connection) -> bool {
        // tokio tracks readiness, an open idle socket costs no syscall here; anything but "no data" is a
        // closed socket or unsolicited data
        let mut buf = [0; 1];
        item.broken || !matches!(item.stream.try_read(&mut buf), Err(err) if err.kind() == ErrorKind::WouldBlock)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use framework::pool::ResourceManager as _;
    use tokio::io::AsyncReadExt as _;
    use tokio::io::AsyncWriteExt as _;
    use tokio::net::TcpListener;
    use tokio::net::TcpStream;
    use tokio::time::sleep;

    use super::Connection;
    use super::ConnectionManager;
    use crate::resp::Value;

    // a server that replies to each command with the next of `replies`, then closes
    async fn connect(replies: &'static [&'static [u8]]) -> Connection {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0; 1024];
            assert_eq!(expect_command(&mut stream, &mut buf).await, b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n");
            stream.write_all(b"%1\r\n+proto\r\n:3\r\n").await.unwrap();
            for reply in replies {
                expect_command(&mut stream, &mut buf).await;
                stream.write_all(reply).await.unwrap();
            }
        });

        let manager = ConnectionManager {
            host: "127.0.0.1".to_owned(),
            port,
            user: "default".to_owned(),
            password: String::new(),
            client: "",
            timeout: Duration::from_millis(200),
            url: "valkey://test",
        };
        manager.create().await.unwrap()
    }

    async fn expect_command<'a>(stream: &mut TcpStream, buf: &'a mut [u8]) -> &'a [u8] {
        let read = stream.read(buf).await.unwrap();
        &buf[..read]
    }

    #[tokio::test]
    async fn error_reply_keeps_connection() {
        let mut connection = connect(&[b"-ERR unknown command\r\n", b":1\r\n", b":2\r\n"]).await;

        let error = connection.execute(&[b"FOO"]).await.unwrap_err();
        assert_eq!(error.message, "failed to call valkey, url=valkey://test, error=ERR unknown command");
        assert!(!ConnectionManager::is_closed(&connection));

        assert_eq!(connection.execute(&[b"INCR", b"key"]).await.unwrap(), Value::Integer(1));
        assert!(!ConnectionManager::is_closed(&connection));
    }

    #[tokio::test]
    async fn partial_reply_times_out() {
        let mut connection = connect(&[b"$10\r\n01234", b"56789\r\n"]).await;

        // the second half is sent when the server gets the next command, which is never sent
        let error = connection.execute(&[b"GET", b"key"]).await.unwrap_err();
        assert_eq!(error.message, "command timed out, url=valkey://test");
        assert!(ConnectionManager::is_closed(&connection));
    }

    #[tokio::test]
    async fn unsolicited_data_breaks_connection() {
        let mut connection = connect(&[b":1\r\n:2\r\n"]).await;

        let error = connection.execute(&[b"INCR", b"key"]).await.unwrap_err();
        assert_eq!(error.message, "unexpected data after reply, url=valkey://test");
        assert!(ConnectionManager::is_closed(&connection));
    }

    #[tokio::test]
    async fn closed_by_server() {
        let mut connection = connect(&[b":1\r\n"]).await;
        assert_eq!(connection.execute(&[b"INCR", b"key"]).await.unwrap(), Value::Integer(1));

        // the server closes after its last reply, seen without a command
        sleep(Duration::from_millis(50)).await;
        assert!(ConnectionManager::is_closed(&connection));

        let error = connection.execute(&[b"INCR", b"key"]).await.unwrap_err();
        assert_eq!(error.message, "connection closed by server, url=valkey://test");
    }
}
