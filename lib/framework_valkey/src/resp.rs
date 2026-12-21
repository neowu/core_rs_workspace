use std::io::Write as _;
use std::str;
use std::str::FromStr;

use framework::exception;
use framework::exception::Exception;

use crate::error_code::VALKEY_ERROR;

// a RESP3 reply; simple, blob and verbatim strings and big numbers are all `String`, sets are `Array`
#[derive(Debug, PartialEq)]
pub(crate) enum Value {
    Null,
    String(Vec<u8>),
    Integer(i64),
    Double(f64),
    Boolean(bool),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Error(String),
}

impl Value {
    pub(crate) fn into_string(self) -> Result<Option<Vec<u8>>, Exception> {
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

// a command is an array of blob strings
// lint: expect(misplaced_item) the wire format stays in one module
pub(crate) fn encode(buf: &mut Vec<u8>, args: &[&[u8]]) {
    write!(buf, "*{}\r\n", args.len()).expect("write to Vec never fails");
    for arg in args {
        write!(buf, "${}\r\n", arg.len()).expect("write to Vec never fails");
        buf.extend_from_slice(arg);
        buf.extend_from_slice(b"\r\n");
    }
}

// returns the reply and its length in bytes, None if buf holds only part of the reply
pub(crate) fn parse(buf: &[u8]) -> Result<Option<(Value, usize)>, Exception> {
    let mut parser = Parser { buf, position: 0 };
    Ok(parser.value()?.map(|value| (value, parser.position)))
}

struct Parser<'a> {
    buf: &'a [u8],
    position: usize,
}

impl<'a> Parser<'a> {
    fn value(&mut self) -> Result<Option<Value>, Exception> {
        let Some(line) = self.line() else { return Ok(None) };
        let Some((&kind, text)) = line.split_first() else {
            return Err(exception!(code = VALKEY_ERROR, "invalid reply, empty line"));
        };
        let value = match kind {
            b'+' | b'(' => Value::String(text.to_vec()),
            b'-' => Value::Error(String::from_utf8_lossy(text).into_owned()),
            b':' => Value::Integer(number(text)?),
            b'_' => Value::Null,
            b'#' => Value::Boolean(text == b"t"),
            b',' => Value::Double(number(text)?),
            b'$' | b'=' | b'!' => {
                let Some(data) = self.take(number(text)?) else { return Ok(None) };
                match kind {
                    b'$' => Value::String(data.to_vec()),
                    // a verbatim string starts with its 3 char encoding and ':', e.g. "txt:"
                    b'=' => Value::String(data.get(4..).unwrap_or_default().to_vec()),
                    _ => Value::Error(String::from_utf8_lossy(data).into_owned()),
                }
            }
            b'*' | b'~' => {
                let len: usize = number(text)?;
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    let Some(item) = self.value()? else { return Ok(None) };
                    items.push(item);
                }
                Value::Array(items)
            }
            b'%' => {
                let len: usize = number(text)?;
                let mut entries = Vec::with_capacity(len);
                for _ in 0..len {
                    let Some(key) = self.value()? else { return Ok(None) };
                    let Some(value) = self.value()? else { return Ok(None) };
                    entries.push((key, value));
                }
                Value::Map(entries)
            }
            // push and attribute are only sent on request (subscribe, client tracking), which is never made
            _ => return Err(exception!(code = VALKEY_ERROR, "unsupported reply type, type={}", char::from(kind))),
        };
        Ok(Some(value))
    }

    fn line(&mut self) -> Option<&'a [u8]> {
        let rest = &self.buf[self.position..];
        let end = rest.windows(2).position(|window| window == b"\r\n")?;
        self.position += end + 2;
        Some(&rest[..end])
    }

    // blob of len bytes followed by CRLF
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let rest = &self.buf[self.position..];
        if rest.len() < len + 2 {
            return None;
        }
        self.position += len + 2;
        Some(&rest[..len])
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
    use super::Value;
    use super::encode;
    use super::parse;

    fn string(value: &str) -> Value {
        Value::String(value.as_bytes().to_vec())
    }

    #[test]
    fn encode_command() {
        let mut buf = Vec::new();
        encode(&mut buf, &[b"SET", b"key", b""]);
        assert_eq!(buf, b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$0\r\n\r\n");
    }

    #[test]
    fn parse_scalar() {
        assert_eq!(parse(b"+OK\r\n").unwrap(), Some((string("OK"), 5)));
        assert_eq!(parse(b"$5\r\nhe\r\nl\r\n").unwrap(), Some((string("he\r\nl"), 11)));
        assert_eq!(parse(b"$0\r\n\r\n").unwrap(), Some((string(""), 6)));
        assert_eq!(parse(b"=7\r\ntxt:abc\r\n").unwrap(), Some((string("abc"), 13)));
        assert_eq!(parse(b"(12345678901234567890\r\n").unwrap(), Some((string("12345678901234567890"), 23)));
        assert_eq!(parse(b":-12\r\n").unwrap(), Some((Value::Integer(-12), 6)));
        assert_eq!(parse(b"_\r\n").unwrap(), Some((Value::Null, 3)));
        assert_eq!(parse(b"#t\r\n").unwrap(), Some((Value::Boolean(true), 4)));
        assert_eq!(parse(b",1.5\r\n").unwrap(), Some((Value::Double(1.5), 6)));
        assert_eq!(parse(b",-inf\r\n").unwrap(), Some((Value::Double(f64::NEG_INFINITY), 7)));
        assert_eq!(parse(b"-ERR unknown\r\n").unwrap(), Some((Value::Error("ERR unknown".to_owned()), 14)));
        assert_eq!(parse(b"!8\r\nERR a\r\nb\r\n").unwrap(), Some((Value::Error("ERR a\r\nb".to_owned()), 14)));
    }

    #[test]
    fn parse_aggregate() {
        let reply = b"%2\r\n+proto\r\n:3\r\n$7\r\nmodules\r\n*2\r\n~1\r\n#f\r\n_\r\n";
        let expected = Value::Map(vec![
            (string("proto"), Value::Integer(3)),
            (string("modules"), Value::Array(vec![Value::Array(vec![Value::Boolean(false)]), Value::Null])),
        ]);
        assert_eq!(parse(reply).unwrap(), Some((expected, reply.len())));
        assert_eq!(parse(b"*0\r\n").unwrap(), Some((Value::Array(vec![]), 4)));
    }

    #[test]
    fn parse_only_first_reply() {
        assert_eq!(parse(b":1\r\n:2\r\n").unwrap(), Some((Value::Integer(1), 4)));
    }

    #[test]
    fn parse_partial_reply() {
        let reply = b"*2\r\n$3\r\nabc\r\n%1\r\n+k\r\n:1\r\n";
        for len in 0..reply.len() {
            assert_eq!(parse(&reply[..len]).unwrap(), None, "len={len}");
        }
    }

    #[test]
    fn parse_invalid_reply() {
        assert_eq!(parse(b">1\r\n+message\r\n").unwrap_err().message, "unsupported reply type, type=>");
        assert_eq!(parse(b"$-1\r\n").unwrap_err().message, "invalid reply, number=-1");
        assert_eq!(parse(b":abc\r\n").unwrap_err().message, "invalid reply, number=abc");
        assert_eq!(parse(b"\r\n").unwrap_err().message, "invalid reply, empty line");
    }

    #[test]
    fn convert() {
        assert_eq!(string("a").into_string().unwrap(), Some(b"a".to_vec()));
        assert_eq!(Value::Null.into_string().unwrap(), None);
        assert_eq!(Value::Integer(2).into_integer().unwrap(), 2);
        assert_eq!(
            Value::Integer(2).into_string().unwrap_err().message,
            "unexpected reply, expected=string, actual=integer"
        );
        assert_eq!(Value::Null.into_integer().unwrap_err().message, "unexpected reply, expected=integer, actual=null");
    }
}
