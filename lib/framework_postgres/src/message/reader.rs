use framework::exception;
use framework::exception::Exception;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt as _;

use super::MAX_BUFFER_SIZE;

const READ_BUFFER_SIZE: usize = 8192;
// the kind and the length, which counts itself but not the kind
const HEADER_SIZE: usize = 5;

pub(crate) struct MessageReader {
    buf: Vec<u8>,
    // where the next message starts, the ones before it are read
    start: usize,
}

impl MessageReader {
    pub(crate) const fn new() -> MessageReader {
        MessageReader { buf: vec![], start: 0 }
    }

    // the body is borrowed from the buffer, so reading a row doesn't allocate
    pub(crate) async fn next<R>(&mut self, stream: &mut R) -> Result<(u8, Body<'_>), Exception>
    where
        R: AsyncRead + Unpin + Send,
    {
        loop {
            self.fill(stream, HEADER_SIZE).await?;
            let mut header = Body { data: &self.buf[self.start..] };
            let [kind] = header.array()?;
            let size = header.i32()?;
            let size = usize::try_from(size)
                .ok()
                .filter(|size| *size >= HEADER_SIZE - 1)
                .ok_or_else(|| exception!("invalid message, size={size}"))?
                + 1;
            self.fill(stream, size).await?;
            let body = self.start + HEADER_SIZE..self.start + size;
            self.start = body.end;
            // notice, parameter status and notification come at any time, and nothing needs them
            if !matches!(kind, b'N' | b'S' | b'A') {
                return Ok((kind, Body { data: &self.buf[body] }));
            }
        }
    }

    // called between statements
    pub(crate) fn shrink(&mut self) {
        if self.buf.capacity() > MAX_BUFFER_SIZE {
            self.buf = self.buf[self.start..].to_vec();
            self.start = 0;
        }
    }

    async fn fill<R>(&mut self, stream: &mut R, size: usize) -> Result<(), Exception>
    where
        R: AsyncRead + Unpin + Send,
    {
        while self.buf.len() - self.start < size {
            self.buf.drain(..self.start);
            self.start = 0;
            self.buf.reserve((size - self.buf.len()).max(READ_BUFFER_SIZE));
            if stream.read_buf(&mut self.buf).await? == 0 {
                return Err(exception!("connection closed by server"));
            }
        }
        Ok(())
    }
}

/// The fields of a message, read in order.
pub(crate) struct Body<'a> {
    pub(crate) data: &'a [u8],
}

impl<'a> Body<'a> {
    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N], Exception> {
        let (bytes, rest) = self.data.split_first_chunk().ok_or_else(end_of_message)?;
        self.data = rest;
        Ok(*bytes)
    }

    pub(crate) fn u16(&mut self) -> Result<u16, Exception> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    pub(crate) fn i32(&mut self) -> Result<i32, Exception> {
        Ok(i32::from_be_bytes(self.array()?))
    }

    pub(crate) fn u32(&mut self) -> Result<u32, Exception> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    pub(crate) fn bytes(&mut self, len: usize) -> Result<&'a [u8], Exception> {
        let (bytes, rest) = self.data.split_at_checked(len).ok_or_else(end_of_message)?;
        self.data = rest;
        Ok(bytes)
    }

    // a string ends with NUL
    pub(crate) fn string(&mut self) -> Result<String, Exception> {
        let len = self.data.iter().position(|byte| *byte == 0).ok_or_else(end_of_message)?;
        let value = String::from_utf8_lossy(&self.data[..len]).into_owned();
        self.data = &self.data[len + 1..];
        Ok(value)
    }
}

fn end_of_message() -> Exception {
    exception!("unexpected end of message")
}

#[cfg(test)]
mod tests {
    use framework::exception::Exception;
    use tokio::io::AsyncReadExt as _;

    use super::Body;
    use super::MessageReader;

    async fn read_all(mut stream: &[u8]) -> Result<Vec<(u8, Vec<u8>)>, Exception> {
        let mut reader = MessageReader::new();
        let mut messages = vec![];
        loop {
            let (kind, body) = reader.next(&mut stream).await?;
            messages.push((kind, body.data.to_vec()));
            if kind == b'Z' {
                return Ok(messages);
            }
        }
    }

    #[tokio::test]
    async fn next() {
        let messages = read_all(b"1\0\0\0\x04D\0\0\0\x07abcZ\0\0\0\x05I").await.unwrap();
        assert_eq!(messages, [(b'1', vec![]), (b'D', b"abc".to_vec()), (b'Z', b"I".to_vec())]);
    }

    #[tokio::test]
    async fn next_skips_async_messages() {
        let messages = read_all(b"N\0\0\0\x05aS\0\0\0\x06a\0A\0\0\0\x04Z\0\0\0\x05T").await.unwrap();
        assert_eq!(messages, [(b'Z', b"T".to_vec())]);
    }

    #[tokio::test]
    async fn next_in_parts() {
        let data = b"D\0\0\0\x07abcZ\0\0\0\x05I";
        for len in 0..data.len() {
            let (first, rest) = data.split_at(len);
            let mut stream = first.chain(rest);
            let mut reader = MessageReader::new();
            let (kind, body) = reader.next(&mut stream).await.unwrap();
            assert_eq!((kind, body.data), (b'D', b"abc".as_slice()), "len={len}");
            let (kind, body) = reader.next(&mut stream).await.unwrap();
            assert_eq!((kind, body.data), (b'Z', b"I".as_slice()), "len={len}");

            read_all(first).await.unwrap_err();
        }
    }

    #[tokio::test]
    async fn shrink_keeps_unread_data() {
        let large = vec![b'x'; 1024 * 1024];
        let mut data = vec![b'D'];
        data.extend(u32::try_from(large.len() + 4).unwrap().to_be_bytes());
        data.extend(&large);
        data.extend(b"Z\0\0\0\x05I");

        let mut stream = data.as_slice();
        let mut reader = MessageReader::new();
        assert_eq!(reader.next(&mut stream).await.unwrap().1.data, large);
        reader.shrink();
        assert!(reader.buf.capacity() < 16 * 1024);
        assert_eq!(reader.next(&mut stream).await.unwrap().0, b'Z');
    }

    #[tokio::test]
    async fn invalid_message() {
        assert_eq!(read_all(b"").await.unwrap_err().message, "connection closed by server");
        assert_eq!(read_all(b"D\0\0\0\x03").await.unwrap_err().message, "invalid message, size=3");
        assert_eq!(read_all(b"D\xff\xff\xff\xff").await.unwrap_err().message, "invalid message, size=-1");
    }

    #[test]
    fn body() {
        let mut body = Body { data: b"\0\x02\0\0\0\x03abc\0xy" };
        assert_eq!(body.u16().unwrap(), 2);
        assert_eq!(body.i32().unwrap(), 3);
        assert_eq!(body.string().unwrap(), "abc");
        assert_eq!(body.bytes(2).unwrap(), b"xy");
        assert_eq!(body.u32().unwrap_err().message, "unexpected end of message");
        body.bytes(1).unwrap_err();
        body.string().unwrap_err();
    }
}
