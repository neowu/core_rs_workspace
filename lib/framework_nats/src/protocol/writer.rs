use bytes::BytesMut;
use framework::exception::Exception;
use framework::write_str;
use serde::Serialize;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt as _;

#[derive(Serialize)]
pub(crate) struct ConnectOptions<'a> {
    pub(crate) name: &'a str,
    pub(crate) lang: &'static str,
    pub(crate) version: &'static str,
    // without it the server replies +OK to every operation
    pub(crate) verbose: bool,
    pub(crate) protocol: u8,
    pub(crate) headers: bool,
    // a request nobody listens to is answered with status 503, not by silence
    pub(crate) no_responders: bool,
}

/// Collects operations, `flush` sends them in one write.
pub(crate) struct ProtocolWriter {
    buf: BytesMut,
}

impl ProtocolWriter {
    pub(crate) fn new() -> ProtocolWriter {
        ProtocolWriter { buf: BytesMut::new() }
    }

    pub(crate) fn connect(&mut self, options: &ConnectOptions<'_>) -> Result<(), Exception> {
        write_str!(self.buf, "CONNECT {}\r\n", serde_json::to_string(options)?);
        Ok(())
    }

    // one subscription per connection
    pub(crate) fn subscribe(&mut self, subject: &str) {
        write_str!(self.buf, "SUB {subject} 1\r\n");
    }

    pub(crate) fn publish(&mut self, subject: &str, reply: Option<&str>, headers: &[(&str, &str)], payload: &[u8]) {
        let kind = if headers.is_empty() { "PUB" } else { "HPUB" };
        write_str!(self.buf, "{kind} {subject} ");
        if let Some(reply) = reply {
            write_str!(self.buf, "{reply} ");
        }
        if headers.is_empty() {
            write_str!(self.buf, "{}\r\n", payload.len());
        } else {
            let mut text = String::from("NATS/1.0\r\n");
            for (name, value) in headers {
                write_str!(text, "{name}: {value}\r\n");
            }
            text.push_str("\r\n");
            write_str!(self.buf, "{} {}\r\n{text}", text.len(), text.len() + payload.len());
        }
        self.buf.extend_from_slice(payload);
        self.buf.extend_from_slice(b"\r\n");
    }

    pub(crate) fn ping(&mut self) {
        self.buf.extend_from_slice(b"PING\r\n");
    }

    pub(crate) fn pong(&mut self) {
        self.buf.extend_from_slice(b"PONG\r\n");
    }

    // cancel safe, what is not sent stays in the buffer
    pub(crate) async fn flush<W>(&mut self, stream: &mut W) -> Result<(), Exception>
    where
        W: AsyncWrite + Unpin + Send,
    {
        while !self.buf.is_empty() {
            stream.write_buf(&mut self.buf).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::ConnectOptions;
    use super::ProtocolWriter;

    #[tokio::test]
    async fn write() {
        let mut writer = ProtocolWriter::new();
        writer.subscribe("_INBOX.1.*");
        writer.publish("a.b", None, &[], b"{}");
        writer.publish("a.b", Some("_INBOX.1.1"), &[], b"");
        writer.publish("a.b", None, &[("client", "demo")], b"{}");
        writer.publish("a.b", Some("_INBOX.1.2"), &[("client", "demo"), ("ref_id", "1")], b"{}");
        writer.ping();
        writer.pong();

        let mut data = vec![];
        writer.flush(&mut data).await.unwrap();
        let expected = [
            "SUB _INBOX.1.* 1",
            "PUB a.b 2",
            "{}",
            "PUB a.b _INBOX.1.1 0",
            "",
            "HPUB a.b 26 28",
            "NATS/1.0",
            "client: demo",
            "",
            "{}",
            "HPUB a.b _INBOX.1.2 37 39",
            "NATS/1.0",
            "client: demo",
            "ref_id: 1",
            "",
            "{}",
            "PING",
            "PONG",
            "",
        ]
        .join("\r\n");
        assert_eq!(String::from_utf8(data).unwrap(), expected);

        let mut data = vec![];
        writer.flush(&mut data).await.unwrap();
        assert!(data.is_empty());
    }

    #[tokio::test]
    async fn connect() {
        let mut writer = ProtocolWriter::new();
        writer
            .connect(&ConnectOptions {
                name: "demo",
                lang: "rust",
                version: "1",
                verbose: false,
                protocol: 1,
                headers: true,
                no_responders: true,
            })
            .unwrap();
        let mut data = vec![];
        writer.flush(&mut data).await.unwrap();
        let expected = r#"{"name":"demo","lang":"rust","version":"1","verbose":false,"protocol":1,"headers":true,"no_responders":true}"#;
        assert_eq!(String::from_utf8(data).unwrap(), format!("CONNECT {expected}\r\n"));
    }
}
