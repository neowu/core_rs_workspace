//! Opens an authenticated connection with plain blocking calls, on a thread of its own: connects are rare, and dns
//! has no non blocking api.

use std::io;
use std::io::ErrorKind;
use std::io::Read as _;
use std::io::Write as _;
use std::net::TcpStream;
use std::net::ToSocketAddrs as _;
use std::time::Duration;

use framework::exception;
use framework::exception::Exception;
use socket2::SockRef;
use socket2::TcpKeepalive;

use crate::error_code::VALKEY_ERROR;
use crate::resp;
use crate::resp::Value;

pub(super) struct Connector {
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) user: String,
    pub(super) password: String,
    pub(super) client: &'static str,
    pub(super) timeout: Duration,
}

impl Connector {
    // the error goes to every waiting caller, so it is text and not an exception, which has one owner
    pub(super) fn connect(&self) -> Result<TcpStream, String> {
        let mut stream = self.open().map_err(|err| format!("failed to connect to valkey, error={err}"))?;
        self.hello(&mut stream).map_err(|err| format!("failed to connect to valkey, error={}", err.message))?;
        Ok(stream)
    }

    fn open(&self) -> io::Result<TcpStream> {
        let mut error = io::Error::new(ErrorKind::NotFound, "host has no address");
        for address in (self.host.as_str(), self.port).to_socket_addrs()? {
            match TcpStream::connect_timeout(&address, self.timeout) {
                Ok(stream) => {
                    self.configure(&stream)?;
                    return Ok(stream);
                }
                Err(err) => error = err,
            }
        }
        Err(error)
    }

    // same as Connection, see spec/valkey.md
    fn configure(&self, stream: &TcpStream) -> io::Result<()> {
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(self.timeout))?;
        let socket = SockRef::from(stream);
        socket.set_tcp_keepalive(
            &TcpKeepalive::new()
                .with_time(Duration::from_secs(25))
                .with_interval(Duration::from_secs(2))
                .with_retries(3),
        )?;
        socket.set_tcp_user_timeout(Some(Duration::from_secs(30)))
    }

    fn hello(&self, stream: &mut TcpStream) -> Result<(), Exception> {
        let mut args: Vec<&[u8]> = Vec::from([b"HELLO".as_slice(), b"3"]);
        if !self.password.is_empty() {
            args.extend([b"AUTH", self.user.as_bytes(), self.password.as_bytes()]);
        }
        if !self.client.is_empty() {
            args.extend([b"SETNAME", self.client.as_bytes()]);
        }
        let mut request = Vec::new();
        resp::encode(&mut request, &args);
        stream.write_all(&request)?;

        let mut reply = Vec::new();
        let mut chunk = [0; 1024];
        let value = loop {
            let read = stream.read(&mut chunk)?;
            if read == 0 {
                return Err(exception!(code = VALKEY_ERROR, "connection closed by server"));
            }
            reply.extend_from_slice(&chunk[..read]);
            if let Some((value, len)) = resp::parse(&reply)? {
                if len != reply.len() {
                    return Err(exception!(code = VALKEY_ERROR, "unexpected data after reply"));
                }
                break value;
            }
        };
        if let Value::Error(error) = value {
            return Err(exception!(code = VALKEY_ERROR, "{error}"));
        }
        stream.set_read_timeout(None)?;
        Ok(())
    }
}
