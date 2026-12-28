use framework::exception;
use framework::exception::Exception;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt as _;

use super::MAX_BUFFER_SIZE;
use crate::column::QueryParam;
use crate::column::write_sized;

const PROTOCOL_VERSION: i32 = 3 << 16;
const BINARY_FORMAT: [u8; 2] = 1_i16.to_be_bytes();

// the messages of one round trip are buffered, then sent with one write
pub(crate) struct MessageWriter {
    buf: Vec<u8>,
}

impl MessageWriter {
    pub(crate) const fn new() -> MessageWriter {
        MessageWriter { buf: vec![] }
    }

    // a message that failed to be written leaves a partial one, so a round trip starts with an empty buffer
    pub(crate) fn clear(&mut self) {
        self.buf.clear();
    }

    pub(crate) async fn send<W>(&mut self, stream: &mut W) -> Result<(), Exception>
    where
        W: AsyncWrite + Unpin + Send,
    {
        stream.write_all(&self.buf).await?;
        self.buf.clear();
        self.buf.shrink_to(MAX_BUFFER_SIZE);
        Ok(())
    }

    // the only message without a kind
    pub(crate) fn startup(&mut self, params: &[(&str, &str)]) -> Result<(), Exception> {
        write_message(&mut self.buf, |buf| {
            buf.extend(PROTOCOL_VERSION.to_be_bytes());
            for (name, value) in params {
                write_string(buf, name)?;
                write_string(buf, value)?;
            }
            buf.push(0);
            Ok(())
        })
    }

    pub(crate) fn sasl_initial_response(&mut self, mechanism: &str, response: &str) -> Result<(), Exception> {
        self.message(b'p', |buf| {
            write_string(buf, mechanism)?;
            write_sized(buf, |buf| {
                buf.extend(response.as_bytes());
                Ok(())
            })
        })
    }

    pub(crate) fn sasl_response(&mut self, response: &str) -> Result<(), Exception> {
        self.message(b'p', |buf| {
            buf.extend(response.as_bytes());
            Ok(())
        })
    }

    pub(crate) fn query(&mut self, sql: &str) -> Result<(), Exception> {
        self.message(b'Q', |buf| write_string(buf, sql))
    }

    // the type of a param is declared rather than inferred by the server, so it is known before the statement is
    // parsed and everything is sent in one round trip
    pub(crate) fn parse(&mut self, name: &str, sql: &str, params: &[&dyn QueryParam]) -> Result<(), Exception> {
        self.message(b'P', |buf| {
            write_string(buf, name)?;
            write_string(buf, sql)?;
            write_count(buf, params.len())?;
            for param in params {
                buf.extend(param.oid().to_be_bytes());
            }
            Ok(())
        })
    }

    pub(crate) fn describe(&mut self, name: &str) -> Result<(), Exception> {
        self.message(b'D', |buf| {
            buf.push(b'S');
            write_string(buf, name)
        })
    }

    pub(crate) fn bind(&mut self, name: &str, params: &[&dyn QueryParam]) -> Result<(), Exception> {
        self.message(b'B', |buf| {
            buf.push(0); // unnamed portal
            write_string(buf, name)?;
            // one format is for all params, the same for the columns below
            write_count(buf, 1)?;
            buf.extend(BINARY_FORMAT);
            write_count(buf, params.len())?;
            for param in params {
                param.write(buf)?;
            }
            write_count(buf, 1)?;
            buf.extend(BINARY_FORMAT);
            Ok(())
        })
    }

    pub(crate) fn execute(&mut self) -> Result<(), Exception> {
        self.message(b'E', |buf| {
            buf.push(0); // unnamed portal
            buf.extend(0_i32.to_be_bytes()); // no row limit
            Ok(())
        })
    }

    pub(crate) fn sync(&mut self) -> Result<(), Exception> {
        self.message(b'S', |_buf| Ok(()))
    }

    fn message(
        &mut self,
        kind: u8,
        write: impl FnOnce(&mut Vec<u8>) -> Result<(), Exception>,
    ) -> Result<(), Exception> {
        self.buf.push(kind);
        write_message(&mut self.buf, write)
    }
}

// unlike the size of a value, the one of a message counts itself
fn write_message(
    buf: &mut Vec<u8>,
    write: impl FnOnce(&mut Vec<u8>) -> Result<(), Exception>,
) -> Result<(), Exception> {
    let start = buf.len();
    buf.extend([0; 4]);
    write(buf)?;
    let size = i32::try_from(buf.len() - start)?;
    buf[start..start + 4].copy_from_slice(&size.to_be_bytes());
    Ok(())
}

fn write_count(buf: &mut Vec<u8>, count: usize) -> Result<(), Exception> {
    let count = u16::try_from(count).map_err(|err| exception!(source = err, "too many params, count={count}"))?;
    buf.extend(count.to_be_bytes());
    Ok(())
}

fn write_string(buf: &mut Vec<u8>, value: &str) -> Result<(), Exception> {
    // what follows NUL would be read as the next field
    if value.as_bytes().contains(&0) {
        return Err(exception!("string must not contain NUL"));
    }
    buf.extend(value.as_bytes());
    buf.push(0);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::MessageWriter;

    #[tokio::test]
    async fn statement() {
        let mut writer = MessageWriter::new();
        writer.parse("s0", "SELECT $1", &[&1_i32]).unwrap();
        writer.describe("s0").unwrap();
        writer.bind("s0", &[&1_i32, &None::<i64>]).unwrap();
        writer.execute().unwrap();
        writer.sync().unwrap();

        let mut data = vec![];
        writer.send(&mut data).await.unwrap();
        let expected: [&[u8]; 5] = [
            b"P\0\0\0\x17s0\0SELECT $1\0\0\x01\0\0\0\x17",
            b"D\0\0\0\x08Ss0\0",
            b"B\0\0\0\x1e\0s0\0\0\x01\0\x01\0\x02\0\0\0\x04\0\0\0\x01\xff\xff\xff\xff\0\x01\0\x01",
            b"E\0\0\0\x09\0\0\0\0\0",
            b"S\0\0\0\x04",
        ];
        assert_eq!(data, expected.concat());
        assert!(writer.buf.is_empty());
    }

    #[test]
    fn startup() {
        let mut writer = MessageWriter::new();
        writer.startup(&[("user", "a")]).unwrap();
        assert_eq!(writer.buf, b"\0\0\0\x10\0\x03\0\0user\0a\0\0");
    }

    #[test]
    fn sasl() {
        let mut writer = MessageWriter::new();
        writer.sasl_initial_response("M", "abc").unwrap();
        writer.sasl_response("de").unwrap();
        assert_eq!(writer.buf, b"p\0\0\0\x0dM\0\0\0\0\x03abcp\0\0\0\x06de");
    }

    #[test]
    fn reject_nul() {
        let mut writer = MessageWriter::new();
        assert_eq!(writer.query("SELECT '\0'").unwrap_err().message, "string must not contain NUL");
    }
}
