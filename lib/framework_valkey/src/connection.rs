use std::io::ErrorKind;
use std::io::IoSlice;
use std::time::Duration;

use bytes::BytesMut;
use framework::exception;
use framework::exception::Exception;
use framework::pool::ResourceManager;
use socket2::SockRef;
use socket2::TcpKeepalive;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::error_code::VALKEY_ERROR;
use crate::resp;
use crate::resp::Value;

pub(crate) struct Connection {
    stream: TcpStream,
    read_buf: BytesMut,
    write_buf: String,
    timeout: Duration,
    // set until the reply is fully read, the connection is discarded at release instead of returned to the pool
    broken: bool,
    url: &'static str,
}

impl Connection {
    pub(crate) async fn execute(&mut self, args: &[&str]) -> Result<Value, Exception> {
        // stays broken on io error, timeout, or when this future is dropped by caller (e.g. outer timeout or
        // select!), the reply is still on the way and would be read as the reply of the next command
        self.broken = true;
        let value = match timeout(self.timeout, self.round_trip(args)).await {
            Ok(result) => result.map_err(|err| {
                exception!(code = VALKEY_ERROR, source = err, "failed to call valkey, url={}", self.url)
            })?,
            Err(_elapsed) => return Err(exception!(code = VALKEY_ERROR, "command timed out, url={}", self.url)),
        };
        self.broken = false;

        // an error reply leaves the connection in sync, it is reused
        if let Value::Error(error) = value {
            return Err(exception!(code = VALKEY_ERROR, "failed to call valkey, url={}, error={error}", self.url));
        }
        Ok(value)
    }

    async fn round_trip(&mut self, args: &[&str]) -> Result<Value, Exception> {
        let mut slices = resp::encode(&mut self.write_buf, args);
        let mut remaining = slices.as_mut_slice();
        while !remaining.is_empty() {
            let written = self.stream.write_vectored(remaining).await?;
            IoSlice::advance_slices(&mut remaining, written);
        }

        let value = resp::read(&mut self.stream, &mut self.read_buf).await?;
        if !self.read_buf.is_empty() {
            return Err(exception!(code = VALKEY_ERROR, "unexpected data after reply"));
        }
        Ok(value)
    }
}

pub(crate) struct ConnectionManager {
    pub(crate) host: String,
    pub(crate) port: u16,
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
            read_buf: BytesMut::new(),
            write_buf: String::new(),
            timeout: self.timeout,
            broken: false,
            url: self.url,
        };

        let mut hello = Vec::from(["HELLO", "3"]);
        if !self.client.is_empty() {
            hello.extend(["SETNAME", self.client]);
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
