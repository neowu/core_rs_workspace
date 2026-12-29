use std::str;
use std::str::FromStr;

use bytes::Buf as _;
use bytes::Bytes;
use bytes::BytesMut;
use framework::exception;
use framework::exception::Exception;
use framework::time::DateTime;
use serde::Deserialize;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt as _;

const READ_BUFFER_SIZE: usize = 16 * 1024;
const HEADER_VERSION: &str = "NATS/1.0";

#[derive(Debug)]
pub(crate) enum ServerOp {
    Info(ServerInfo),
    Message(Message),
    Ping,
    Pong,
    Ok,
    Error(String),
}

#[derive(Debug, Deserialize)]
pub(crate) struct ServerInfo {
    pub(crate) server_name: String,
    pub(crate) max_payload: usize,
    #[serde(default)]
    pub(crate) tls_required: bool,
}

// headers and payload are slices of the read buffer
#[derive(Debug)]
pub(crate) struct Message {
    pub(crate) subject: String,
    pub(crate) reply: Option<String>,
    headers: Bytes,
    pub(crate) payload: Bytes,
}

impl Message {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        let headers = str::from_utf8(&self.headers).ok()?;
        headers.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            (key == name).then(|| value.trim())
        })
    }

    // code and description, set by the server on a message of its own, e.g. "NATS/1.0 503"
    pub(crate) fn status(&self) -> Option<(u16, &str)> {
        let line = self.headers.split(|byte| *byte == b'\r').next()?;
        let status = str::from_utf8(line).ok()?.strip_prefix(HEADER_VERSION)?.trim();
        let (code, description) = status.split_once(' ').unwrap_or((status, ""));
        Some((code.parse().ok()?, description))
    }

    pub(crate) fn into_ack_subject(self) -> String {
        self.reply.expect("a jetstream message has an ack subject")
    }

    // the time the stream stored it; the 8th of the 9 tokens of an ack subject, the 10th of a longer one, which starts
    // with the domain and account
    pub(crate) fn timestamp(&self) -> Option<DateTime> {
        let subject = self.reply.as_deref()?;
        let index = if subject.split('.').count() == 9 { 7 } else { 9 };
        let nanos = subject.split('.').nth(index)?.parse().ok()?;
        DateTime::from_unix_timestamp_nanos(nanos).ok()
    }
}

enum Parsed {
    Op(ServerOp),
    // at least this many bytes are missing, 0 if not known yet
    Incomplete(usize),
}

pub(crate) struct ProtocolReader {
    buf: BytesMut,
}

impl ProtocolReader {
    pub(crate) fn new() -> ProtocolReader {
        ProtocolReader { buf: BytesMut::new() }
    }

    // cancel safe, an op leaves the buffer only once it is complete
    pub(crate) async fn next<R>(&mut self, stream: &mut R) -> Result<ServerOp, Exception>
    where
        R: AsyncRead + Unpin + Send,
    {
        loop {
            let missing = match self.parse()? {
                Parsed::Op(op) => return Ok(op),
                Parsed::Incomplete(missing) => missing,
            };
            self.reserve(missing);
            if stream.read_buf(&mut self.buf).await? == 0 {
                return Err(exception!("connection closed by server"));
            }
        }
    }

    // an op that is already received
    pub(crate) fn received(&mut self) -> Result<Option<ServerOp>, Exception> {
        match self.parse()? {
            Parsed::Op(op) => Ok(Some(op)),
            Parsed::Incomplete(_) => Ok(None),
        }
    }

    pub(crate) fn buffer(&mut self) -> &mut BytesMut {
        self.reserve(0);
        &mut self.buf
    }

    // reuses the allocation once the messages in it are dropped
    fn reserve(&mut self, missing: usize) {
        self.buf.reserve(missing.max(READ_BUFFER_SIZE));
    }

    fn parse(&mut self) -> Result<Parsed, Exception> {
        let Some(end) = self.buf.iter().position(|byte| *byte == b'\n') else { return Ok(Parsed::Incomplete(0)) };
        let line = str::from_utf8(&self.buf[..end])?.trim_ascii_end();
        let (kind, args) = line.split_once(' ').unwrap_or((line, ""));
        let op = match kind {
            "MSG" | "HMSG" => return self.message(end + 1),
            "PING" => ServerOp::Ping,
            "PONG" => ServerOp::Pong,
            "+OK" => ServerOp::Ok,
            "-ERR" => ServerOp::Error(args.trim_matches('\'').to_owned()),
            "INFO" => ServerOp::Info(serde_json::from_str(args)?),
            _ => return Err(exception!("unsupported operation, line={line}")),
        };
        self.buf.advance(end + 1);
        Ok(Parsed::Op(op))
    }

    // MSG <subject> <sid> [reply] <size>
    // HMSG <subject> <sid> [reply] <header size> <total size>
    fn message(&mut self, start: usize) -> Result<Parsed, Exception> {
        let line = str::from_utf8(&self.buf[..start])?.trim_ascii_end();
        let invalid = || exception!("invalid message, line={line}");

        let (kind, args) = line.split_once(' ').ok_or_else(invalid)?;
        let (mut args, size) = args.rsplit_once(' ').ok_or_else(invalid)?;
        let size: usize = number(size)?;
        let header_size = if kind == "HMSG" {
            let (rest, value) = args.rsplit_once(' ').ok_or_else(invalid)?;
            args = rest;
            number(value)?
        } else {
            0
        };
        if header_size > size {
            return Err(invalid());
        }
        let end = start + size + 2;
        if self.buf.len() < end {
            return Ok(Parsed::Incomplete(end - self.buf.len()));
        }

        // one subscription per connection, the sid tells nothing
        let (subject, sid) = args.split_once(' ').ok_or_else(invalid)?;
        let subject = subject.to_owned();
        let reply = sid.split_once(' ').map(|(_, reply)| reply.to_owned());
        self.buf.advance(start);
        let headers = self.buf.split_to(header_size).freeze();
        let payload = self.buf.split_to(size - header_size).freeze();
        self.buf.advance(2);
        Ok(Parsed::Op(ServerOp::Message(Message { subject, reply, headers, payload })))
    }
}

fn number<T: FromStr>(text: &str) -> Result<T, Exception> {
    text.parse().ok().ok_or_else(|| exception!("invalid message, number={text}"))
}

#[cfg(test)]
mod tests {
    use framework::exception::Exception;
    use tokio::io::AsyncReadExt as _;

    use super::Message;
    use super::ProtocolReader;
    use super::ServerOp;

    async fn read(mut data: &[u8]) -> Result<ServerOp, Exception> {
        ProtocolReader::new().next(&mut data).await
    }

    async fn message(data: &[u8]) -> Message {
        match read(data).await.unwrap() {
            ServerOp::Message(message) => message,
            op => panic!("must be a message, op={op:?}"),
        }
    }

    #[tokio::test]
    async fn next() {
        assert!(matches!(read(b"PING\r\n").await.unwrap(), ServerOp::Ping));
        assert!(matches!(read(b"PONG\r\n").await.unwrap(), ServerOp::Pong));
        assert!(matches!(read(b"+OK\r\n").await.unwrap(), ServerOp::Ok));
        assert!(
            matches!(read(b"-ERR 'Stale Connection'\r\n").await.unwrap(), ServerOp::Error(error) if error == "Stale Connection")
        );
        let info = br#"INFO {"server_name":"nats","max_payload":1024,"headers":true}"#;
        assert!(
            matches!(read(&[info, b" \r\n".as_slice()].concat()).await.unwrap(), ServerOp::Info(info) if info.max_payload == 1024 && !info.tls_required)
        );
    }

    #[tokio::test]
    async fn next_message() {
        let raw = message(b"MSG log.action 1 5\r\nhe\r\nl\r\n").await;
        assert_eq!((raw.subject.as_str(), raw.reply.as_deref(), &*raw.payload), ("log.action", None, &b"he\r\nl"[..]));
        assert_eq!((raw.header("client"), raw.status()), (None, None));

        let raw = message(b"MSG log.action 1 $JS.ACK.log 0\r\n\r\n").await;
        assert_eq!((raw.reply.as_deref(), raw.payload.len()), (Some("$JS.ACK.log"), 0));

        let raw = message(b"HMSG a.b 1 reply 38 40\r\nNATS/1.0\r\nclient: demo\r\nref_id:1:2\r\n\r\n{}\r\n").await;
        assert_eq!((raw.reply.as_deref(), &*raw.payload), (Some("reply"), &b"{}"[..]));
        assert_eq!((raw.header("client"), raw.header("ref_id")), (Some("demo"), Some("1:2")));
        assert_eq!((raw.header("Client"), raw.status()), (None, None));
    }

    #[tokio::test]
    async fn status() {
        let raw = message(b"HMSG _INBOX.1 1 16 16\r\nNATS/1.0 503\r\n\r\n\r\n").await;
        assert_eq!(raw.status(), Some((503, "")));
        let raw = message(b"HMSG _INBOX.1 1 28 28\r\nNATS/1.0 404 No Messages\r\n\r\n\r\n").await;
        assert_eq!(raw.status(), Some((404, "No Messages")));
    }

    // what a dropped `next` read stays in the buffer
    #[tokio::test]
    async fn next_in_parts() {
        let data = b"HMSG a.b 1 reply 26 28\r\nNATS/1.0\r\nclient: demo\r\n\r\n{}\r\nPING\r\n";
        for len in 0..data.len() - 6 {
            let (mut first, mut rest) = data.split_at(len);
            let mut reader = ProtocolReader::new();
            let error = reader.next(&mut first).await.unwrap_err();
            assert_eq!(error.message, "connection closed by server", "len={len}");
            assert!(matches!(reader.next(&mut rest).await.unwrap(), ServerOp::Message(raw) if &*raw.payload == b"{}"));
            assert!(matches!(reader.received().unwrap(), Some(ServerOp::Ping)), "len={len}");
            assert!(reader.received().unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn next_larger_than_buffer() {
        let payload = "x".repeat(1024 * 1024);
        let data = format!("MSG a 1 {}\r\n{payload}\r\nPING\r\n", payload.len());
        let mut stream = data.as_bytes().chain(b"".as_slice());
        let mut reader = ProtocolReader::new();
        assert!(
            matches!(reader.next(&mut stream).await.unwrap(), ServerOp::Message(raw) if *raw.payload == *payload.as_bytes())
        );
        assert!(matches!(reader.next(&mut stream).await.unwrap(), ServerOp::Ping));
    }

    #[tokio::test]
    async fn invalid() {
        assert_eq!(read(b"HELLO 1\r\n").await.unwrap_err().message, "unsupported operation, line=HELLO 1");
        assert_eq!(read(b"MSG a\r\n").await.unwrap_err().message, "invalid message, line=MSG a");
        assert_eq!(read(b"MSG a 1 -1\r\n").await.unwrap_err().message, "invalid message, number=-1");
        assert_eq!(read(b"HMSG a 1 5 4\r\n").await.unwrap_err().message, "invalid message, line=HMSG a 1 5 4");
    }

    #[tokio::test]
    async fn timestamp() {
        let time = "1700000000000000000";
        for (reply, expected) in [
            (format!("$JS.ACK.log.durable.1.2.3.{time}.0"), Some(1_700_000_000)),
            (format!("$JS.ACK.domain.account.log.durable.1.2.3.{time}.0.random"), Some(1_700_000_000)),
            ("_INBOX.1.1".to_owned(), None),
        ] {
            let message = message(format!("MSG log.action 1 {reply} 0\r\n\r\n").as_bytes()).await;
            assert_eq!(message.timestamp().map(|time| time.unix_timestamp_millis() / 1000), expected, "reply={reply}");
        }
    }
}
