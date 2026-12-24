//! What the io thread needs from the kernel, implemented by io_uring and by epoll.

use std::io;
use std::net::TcpStream;
use std::os::fd::BorrowedFd;
use std::time::Duration;

pub(super) enum Wait {
    // submit and collect what is ready
    Now,
    For(Duration),
    Forever,
}

pub(super) enum Event {
    // buf comes back with the bytes appended, none is end of stream
    Received { connection: usize, buf: Vec<u8>, result: io::Result<usize> },
    // buf comes back once all of it is written
    Sent { connection: usize, buf: Vec<u8>, result: io::Result<()> },
    // the kernel is done with the buffers of a closed connection, its slot can be opened again
    Closed { connection: usize },
}

/// A buffer is moved in and comes back in an `Event`, no caller can touch or free it while the kernel uses it.
/// At most one `recv` and one `send` per connection at a time.
pub(super) trait Backend: Sized {
    fn new(connections: usize, wake: BorrowedFd<'_>) -> io::Result<Self>;

    fn open(&mut self, connection: usize, stream: TcpStream) -> io::Result<()>;

    // appends to buf, which must have spare capacity
    fn recv(&mut self, connection: usize, buf: Vec<u8>);

    // returns buf if it is written already
    fn send(&mut self, connection: usize, buf: Vec<u8>) -> io::Result<Option<Vec<u8>>>;

    // returns true if closed at once, otherwise Event::Closed follows; no other event of the connection does
    fn close(&mut self, connection: usize) -> bool;

    fn wait(&mut self, wait: Wait, events: &mut Vec<Event>) -> io::Result<()>;
}
