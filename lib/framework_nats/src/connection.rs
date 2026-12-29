use std::io::ErrorKind;

use framework::exception;
use framework::exception::Exception;
use framework::log::id_generator;
use framework::time::DateTime;
use tokio::net::TcpStream;

use crate::error_code::NATS_ERROR;
use crate::error_code::NATS_MESSAGE_TOO_LARGE;
use crate::protocol::ConnectOptions;
use crate::protocol::Message;
use crate::protocol::ProtocolReader;
use crate::protocol::ProtocolWriter;
use crate::protocol::ServerOp;

// a request nobody listens to, for jetstream: no such stream / consumer, or it has no leader
const NO_RESPONDERS: u16 = 503;

enum Received {
    Message(Message),
    Pong,
}

/// A connection with one subscription, its inbox, where replies and pulled messages arrive.
pub(crate) struct Connection {
    stream: TcpStream,
    reader: ProtocolReader,
    writer: ProtocolWriter,
    inbox: String,
    replies: u64,
    pub(crate) max_payload: usize,
    pub(crate) server_name: String,
}

impl Connection {
    pub(crate) async fn login(mut stream: TcpStream, name: &str) -> Result<Connection, Exception> {
        let mut reader = ProtocolReader::new();
        let ServerOp::Info(info) = reader.next(&mut stream).await? else {
            return Err(exception!("server must send info first"));
        };
        if info.tls_required {
            return Err(exception!("tls is not supported, server={}", info.server_name));
        }

        let inbox = format!("_INBOX.{}", id_generator::next_id(DateTime::now().unix_timestamp_millis()));
        let mut writer = ProtocolWriter::new();
        writer.connect(&ConnectOptions {
            name,
            lang: "rust",
            version: env!("CARGO_PKG_VERSION"),
            verbose: false,
            protocol: 1,
            headers: true,
            no_responders: true,
        })?;
        writer.subscribe(&format!("{inbox}.*"));

        let mut connection = Connection {
            stream,
            reader,
            writer,
            inbox,
            replies: 0,
            max_payload: info.max_payload,
            server_name: info.server_name,
        };
        // the pong tells that the login is accepted
        connection.flush().await?;
        Ok(connection)
    }

    // a subject of the inbox, for one request
    pub(crate) fn reply_subject(&mut self) -> String {
        self.replies += 1;
        format!("{}.{}", self.inbox, self.replies)
    }

    pub(crate) async fn request(&mut self, subject: &str, payload: &[u8]) -> Result<Message, Exception> {
        self.check_size(&[], payload)?;
        let reply = self.reply_subject();
        self.writer.publish(subject, Some(&reply), &[], payload);
        let message = loop {
            let message = self.next().await?;
            if message.subject == reply {
                break message;
            }
        };

        if let Some((NO_RESPONDERS, _)) = message.status() {
            return Err(exception!(code = NATS_ERROR, "no responders, subject={subject}"));
        }
        Ok(message)
    }

    // sent without waiting for the server, `flush` tells whether it got the messages
    pub(crate) async fn publish(
        &mut self,
        subject: &str,
        reply: Option<&str>,
        payload: &[u8],
    ) -> Result<(), Exception> {
        self.check_size(&[], payload)?;
        self.writer.publish(subject, reply, &[], payload);
        self.writer.flush(&mut self.stream).await
    }

    // sent by the next `next` or `flush`
    pub(crate) fn enqueue(
        &mut self,
        subject: &str,
        reply: Option<u64>,
        headers: &[(&str, &str)],
        payload: &[u8],
    ) -> Result<(), Exception> {
        self.check_size(headers, payload)?;
        let reply = reply.map(|reply| format!("{}.{reply}", self.inbox));
        self.writer.publish(subject, reply.as_deref(), headers, payload);
        Ok(())
    }

    // for a connection that only publishes, nothing else reads on it and an unanswered ping closes it
    pub(crate) fn answer_pings(&mut self) -> Result<(), Exception> {
        while let Some(op) = self.reader.received()? {
            self.handle(op)?;
        }
        Ok(())
    }

    // the server handles operations in order, its pong tells that it handled everything sent before
    pub(crate) async fn flush(&mut self) -> Result<(), Exception> {
        self.writer.ping();
        while !matches!(self.receive().await?, Received::Pong) {}
        Ok(())
    }

    // cancel safe; also answers the pings of the server, which closes a connection that doesn't
    pub(crate) async fn next(&mut self) -> Result<Message, Exception> {
        loop {
            if let Received::Message(message) = self.receive().await? {
                return Ok(message);
            }
        }
    }

    async fn receive(&mut self) -> Result<Received, Exception> {
        loop {
            self.writer.flush(&mut self.stream).await?;
            let op = self.reader.next(&mut self.stream).await?;
            if let Some(received) = self.handle(op)? {
                return Ok(received);
            }
        }
    }

    fn handle(&mut self, op: ServerOp) -> Result<Option<Received>, Exception> {
        match op {
            ServerOp::Message(message) => Ok(Some(Received::Message(message))),
            ServerOp::Pong => Ok(Some(Received::Pong)),
            ServerOp::Ping => {
                self.writer.pong();
                Ok(None)
            }
            // info is sent again when the cluster changes, servers are only the configured ones
            ServerOp::Info(_) | ServerOp::Ok => Ok(None),
            ServerOp::Error(error) => Err(exception!("server error, error={error}")),
        }
    }

    // the server closes the connection if a message is too large
    fn check_size(&self, headers: &[(&str, &str)], payload: &[u8]) -> Result<(), Exception> {
        check_size(headers, payload, self.max_payload)
    }

    // reads what arrived while idle, e.g. a ping, which is answered by the next call
    pub(crate) fn is_closed(&mut self) -> bool {
        loop {
            match self.stream.try_read_buf(self.reader.buffer()) {
                Ok(0) => return true,
                Ok(_) => {}
                Err(err) => return err.kind() != ErrorKind::WouldBlock,
            }
        }
    }
}

pub(crate) fn check_size(headers: &[(&str, &str)], payload: &[u8], max: usize) -> Result<(), Exception> {
    let mut size = payload.len();
    if !headers.is_empty() {
        size += "NATS/1.0\r\n\r\n".len();
        size += headers.iter().map(|(name, value)| name.len() + value.len() + ": \r\n".len()).sum::<usize>();
    }
    if size > max {
        return Err(exception!(code = NATS_MESSAGE_TOO_LARGE, "message is too large, size={size}, max={max}"));
    }
    Ok(())
}
