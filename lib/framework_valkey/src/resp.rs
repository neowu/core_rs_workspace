use std::io::IoSlice;
use std::str;
use std::str::FromStr;

use bytes::Buf as _;
use bytes::Bytes;
use bytes::BytesMut;
use framework::exception;
use framework::exception::Exception;
use framework::write_str;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt as _;

use crate::error_code::VALKEY_ERROR;
use crate::string::ValkeyString;

const READ_BUFFER_SIZE: usize = 4096;

// a RESP3 reply; simple, blob and verbatim strings and big numbers are all `String`, sets are `Array`
#[derive(Debug, PartialEq)]
pub(crate) enum Value {
    Null,
    String(ValkeyString),
    Integer(i64),
    Double(f64),
    Boolean(bool),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Error(ValkeyString),
}

impl Value {
    pub(crate) fn into_string(self) -> Result<Option<ValkeyString>, Exception> {
        match self {
            Value::String(value) => Ok(Some(value)),
            Value::Null => Ok(None),
            // lint: expect(wildcard_match) every other type is unexpected
            value => Err(value.unexpected("string")),
        }
    }

    pub(crate) fn into_integer(self) -> Result<i64, Exception> {
        match self {
            Value::Integer(value) => Ok(value),
            // lint: expect(wildcard_match) every other type is unexpected
            value => Err(value.unexpected("integer")),
        }
    }

    fn unexpected(&self, expected: &str) -> Exception {
        let actual = match self {
            Value::Null => "null",
            Value::String(_) => "string",
            Value::Integer(_) => "integer",
            Value::Double(_) => "double",
            Value::Boolean(_) => "boolean",
            Value::Array(_) => "array",
            Value::Map(_) => "map",
            Value::Error(_) => "error",
        };
        exception!(code = VALKEY_ERROR, "unexpected reply, expected={expected}, actual={actual}")
    }
}

// a command is an array of blob strings; only the framing is written to buf, the args are sent from where they are
// lint: expect(misplaced_item) the wire format stays in one module
pub(crate) fn encode<'a>(buf: &'a mut String, args: &[&'a str]) -> Vec<IoSlice<'a>> {
    buf.clear();
    write_str!(buf, "*{}", args.len());
    let mut ends = Vec::with_capacity(args.len());
    for arg in args {
        write_str!(buf, "\r\n${}\r\n", arg.len());
        ends.push(buf.len());
    }
    buf.push_str("\r\n");

    let mut slices = Vec::with_capacity(args.len() * 2 + 1);
    let mut start = 0;
    for (arg, end) in args.iter().zip(ends) {
        slices.push(IoSlice::new(&buf.as_bytes()[start..end]));
        slices.push(IoSlice::new(arg.as_bytes()));
        start = end;
    }
    slices.push(IoSlice::new(&buf.as_bytes()[start..]));
    slices
}

// reads one reply, buf keeps what the server sent after it
pub(crate) async fn read<R>(stream: &mut R, buf: &mut BytesMut) -> Result<Value, Exception>
where
    R: AsyncRead + Unpin + Send,
{
    Reader { stream, buf }.value().await
}

struct Reader<'a, R> {
    stream: &'a mut R,
    buf: &'a mut BytesMut,
}

impl<R> Reader<'_, R>
where
    R: AsyncRead + Unpin + Send,
{
    async fn value(&mut self) -> Result<Value, Exception> {
        let mut text = self.line().await?;
        if text.is_empty() {
            return Err(exception!(code = VALKEY_ERROR, "invalid reply, empty line"));
        }
        let kind = text.get_u8();
        let value = match kind {
            b'+' | b'(' => Value::String(ValkeyString::new(text)?),
            b'-' => Value::Error(ValkeyString::new(text)?),
            b':' => Value::Integer(number(&text)?),
            b'_' => Value::Null,
            b'#' => Value::Boolean(text == "t"),
            b',' => Value::Double(number(&text)?),
            b'$' => Value::String(ValkeyString::new(self.blob(number(&text)?).await?)?),
            // a verbatim string starts with its 3 char encoding and ':', e.g. "txt:"
            b'=' => Value::String(ValkeyString::new(self.blob(number(&text)?).await?.slice(4..))?),
            b'!' => Value::Error(ValkeyString::new(self.blob(number(&text)?).await?)?),
            b'*' | b'~' => {
                let len: usize = number(&text)?;
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(Box::pin(self.value()).await?);
                }
                Value::Array(items)
            }
            b'%' => {
                let len: usize = number(&text)?;
                let mut entries = Vec::with_capacity(len);
                for _ in 0..len {
                    let key = Box::pin(self.value()).await?;
                    let value = Box::pin(self.value()).await?;
                    entries.push((key, value));
                }
                Value::Map(entries)
            }
            // push and attribute are only sent on request (subscribe, client tracking), which is never made
            _ => return Err(exception!(code = VALKEY_ERROR, "unsupported reply type, type={}", char::from(kind))),
        };
        Ok(value)
    }

    async fn line(&mut self) -> Result<Bytes, Exception> {
        loop {
            if let Some(end) = self.buf.windows(2).position(|window| window == b"\r\n") {
                let line = self.buf.split_to(end).freeze();
                self.buf.advance(2);
                return Ok(line);
            }
            // reuses the allocation once the strings of the previous reply are dropped
            self.buf.reserve(READ_BUFFER_SIZE);
            if self.stream.read_buf(self.buf).await? == 0 {
                return Err(exception!(code = VALKEY_ERROR, "connection closed by server"));
            }
        }
    }

    // blob of len bytes followed by CRLF
    async fn blob(&mut self, len: usize) -> Result<Bytes, Exception> {
        if self.buf.len() >= len + 2 {
            let blob = self.buf.split_to(len).freeze();
            self.buf.advance(2);
            return Ok(blob);
        }
        // the rest is read right into an allocation of its own, so the buffer of the connection never grows
        let mut blob = BytesMut::zeroed(len + 2);
        let received = self.buf.split();
        blob[..received.len()].copy_from_slice(&received);
        self.stream.read_exact(&mut blob[received.len()..]).await?;
        blob.truncate(len);
        Ok(blob.freeze())
    }
}

fn number<T: FromStr>(text: &[u8]) -> Result<T, Exception> {
    str::from_utf8(text)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| exception!(code = VALKEY_ERROR, "invalid reply, number={}", String::from_utf8_lossy(text)))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use bytes::BytesMut;
    use framework::exception::Exception;
    use tokio::io::AsyncReadExt as _;

    use super::Value;
    use super::encode;
    use super::read;
    use crate::string::ValkeyString;

    fn string(value: &'static str) -> Value {
        Value::String(text(value))
    }

    fn text(value: &'static str) -> ValkeyString {
        ValkeyString::new(Bytes::from_static(value.as_bytes())).unwrap()
    }

    // returns the reply and the bytes left after it
    async fn parse(mut reply: &[u8]) -> Result<(Value, usize), Exception> {
        let mut buf = BytesMut::new();
        let value = read(&mut reply, &mut buf).await?;
        Ok((value, buf.len()))
    }

    #[test]
    fn encode_command() {
        let mut buf = String::from("previous");
        let value = "value";
        let slices = encode(&mut buf, &["SET", "key", value, ""]);
        let command: Vec<u8> = slices.iter().flat_map(|slice| slice.to_vec()).collect();
        assert_eq!(command, b"*4\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n$0\r\n\r\n");
        assert_eq!(slices[5].as_ptr(), value.as_ptr());
    }

    #[tokio::test]
    async fn read_scalar() {
        assert_eq!(parse(b"+OK\r\n").await.unwrap(), (string("OK"), 0));
        assert_eq!(parse(b"$5\r\nhe\r\nl\r\n").await.unwrap(), (string("he\r\nl"), 0));
        assert_eq!(parse(b"$0\r\n\r\n").await.unwrap(), (string(""), 0));
        assert_eq!(parse("$3\r\n界\r\n".as_bytes()).await.unwrap(), (string("界"), 0));
        assert_eq!(parse(b"=7\r\ntxt:abc\r\n").await.unwrap(), (string("abc"), 0));
        assert_eq!(parse(b"(12345678901234567890\r\n").await.unwrap(), (string("12345678901234567890"), 0));
        assert_eq!(parse(b":-12\r\n").await.unwrap(), (Value::Integer(-12), 0));
        assert_eq!(parse(b"_\r\n").await.unwrap(), (Value::Null, 0));
        assert_eq!(parse(b"#t\r\n").await.unwrap(), (Value::Boolean(true), 0));
        assert_eq!(parse(b",1.5\r\n").await.unwrap(), (Value::Double(1.5), 0));
        assert_eq!(parse(b",-inf\r\n").await.unwrap(), (Value::Double(f64::NEG_INFINITY), 0));
        assert_eq!(parse(b"-ERR unknown\r\n").await.unwrap(), (Value::Error(text("ERR unknown")), 0));
        assert_eq!(parse(b"!8\r\nERR a\r\nb\r\n").await.unwrap(), (Value::Error(text("ERR a\r\nb")), 0));
    }

    #[tokio::test]
    async fn read_aggregate() {
        let reply = b"%2\r\n+proto\r\n:3\r\n$7\r\nmodules\r\n*2\r\n~1\r\n#f\r\n_\r\n";
        let expected = Value::Map(vec![
            (string("proto"), Value::Integer(3)),
            (string("modules"), Value::Array(vec![Value::Array(vec![Value::Boolean(false)]), Value::Null])),
        ]);
        assert_eq!(parse(reply).await.unwrap(), (expected, 0));
        assert_eq!(parse(b"*0\r\n").await.unwrap(), (Value::Array(vec![]), 0));
    }

    #[tokio::test]
    async fn read_only_first_reply() {
        assert_eq!(parse(b":1\r\n:2\r\n").await.unwrap(), (Value::Integer(1), 4));
    }

    #[tokio::test]
    async fn read_reply_in_parts() {
        let reply = b"*2\r\n$3\r\nabc\r\n%1\r\n+k\r\n:1\r\n";
        let expected = Value::Array(vec![string("abc"), Value::Map(vec![(string("k"), Value::Integer(1))])]);
        for len in 0..reply.len() {
            let (first, rest) = reply.split_at(len);
            let mut buf = BytesMut::new();
            assert_eq!(read(&mut first.chain(rest), &mut buf).await.unwrap(), expected, "len={len}");
            assert!(buf.is_empty(), "len={len}");

            parse(first).await.unwrap_err();
        }
    }

    #[tokio::test]
    async fn read_does_not_copy_or_grow_buffer() {
        let mut buf = BytesMut::with_capacity(4096);
        let allocation = buf.as_ptr();

        // the string is a slice of the buffer, after "$5\r\n", and the buffer is reused once it is dropped
        for _ in 0..3 {
            let value =
                read(&mut b"$5\r\nhello\r\n".as_slice(), &mut buf).await.unwrap().into_string().unwrap().unwrap();
            assert_eq!(value.as_ptr(), allocation.wrapping_add(4));
        }

        let large = "x".repeat(1024 * 1024);
        let reply = format!("${}\r\n{large}\r\n", large.len());
        let value = read(&mut reply.as_bytes(), &mut buf).await.unwrap().into_string().unwrap().unwrap();
        assert_eq!(*value, *large);

        let value = read(&mut b"+OK\r\n".as_slice(), &mut buf).await.unwrap().into_string().unwrap().unwrap();
        assert_eq!(value.as_ptr(), allocation.wrapping_add(1));
    }

    #[tokio::test]
    async fn read_invalid_reply() {
        assert_eq!(parse(b">1\r\n+message\r\n").await.unwrap_err().message, "unsupported reply type, type=>");
        assert_eq!(parse(b"$-1\r\n").await.unwrap_err().message, "invalid reply, number=-1");
        assert_eq!(parse(b":abc\r\n").await.unwrap_err().message, "invalid reply, number=abc");
        assert_eq!(parse(b"\r\n").await.unwrap_err().message, "invalid reply, empty line");
        assert_eq!(parse(b"$1\r\n\xff\r\n").await.unwrap_err().message, "invalid reply, string is not utf-8");
        assert_eq!(parse(b"").await.unwrap_err().message, "connection closed by server");
    }

    #[test]
    fn convert() {
        assert_eq!(string("a").into_string().unwrap(), Some(text("a")));
        assert_eq!(Value::Null.into_string().unwrap(), None);
        assert_eq!(Value::Integer(2).into_integer().unwrap(), 2);
        assert_eq!(
            Value::Integer(2).into_string().unwrap_err().message,
            "unexpected reply, expected=string, actual=integer"
        );
        assert_eq!(Value::Null.into_integer().unwrap_err().message, "unexpected reply, expected=integer, actual=null");
    }
}
