//! epoll behind the same interface: for hosts that block io_uring, and to measure what io_uring itself brings.

use std::io;
use std::io::ErrorKind;
use std::io::Write as _;
use std::iter;
use std::net::TcpStream;
use std::os::fd::AsRawFd as _;
use std::os::fd::BorrowedFd;
use std::os::fd::FromRawFd as _;
use std::os::fd::OwnedFd;
use std::os::fd::RawFd;

use crate::pipelined::backend::Backend;
use crate::pipelined::backend::Event;
use crate::pipelined::backend::Wait;

const WAKE: u64 = u64::MAX;

struct Socket {
    stream: TcpStream,
    recv: Option<Vec<u8>>,
    // the rest of a send the socket had no room for, and how much of it is written
    send: Option<(Vec<u8>, usize)>,
}

pub(super) struct Epoll {
    epoll: OwnedFd,
    sockets: Vec<Option<Socket>>,
    ready: Vec<libc::epoll_event>,
}

impl Epoll {
    fn control(&self, operation: i32, fd: RawFd, events: i32, data: u64) -> io::Result<()> {
        let mut event = libc::epoll_event { events: events.cast_unsigned(), u64: data };
        // SAFETY: epoll is open, event is valid for the call and not kept
        let result = unsafe { libc::epoll_ctl(self.epoll.as_raw_fd(), operation, fd, &raw mut event) };
        if result < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
    }

    fn readable(&mut self, connection: usize) -> Option<Event> {
        let socket = self.sockets[connection].as_mut()?;
        let mut buf = socket.recv.take()?;
        let result = read_spare(&socket.stream, &mut buf);
        if let Err(err) = &result
            && err.kind() == ErrorKind::WouldBlock
        {
            socket.recv = Some(buf);
            return None;
        }
        Some(Event::Received { connection, buf, result })
    }

    fn writable(&mut self, connection: usize) -> Option<Event> {
        let socket = self.sockets[connection].as_mut()?;
        let (buf, mut written) = socket.send.take()?;
        let result = match write_rest(&mut socket.stream, &buf, &mut written) {
            Ok(false) => {
                socket.send = Some((buf, written));
                return None;
            }
            Ok(true) => {
                let fd = socket.stream.as_raw_fd();
                self.control(libc::EPOLL_CTL_MOD, fd, libc::EPOLLIN, connection as u64)
            }
            Err(err) => Err(err),
        };
        Some(Event::Sent { connection, buf, result })
    }
}

impl Backend for Epoll {
    fn new(connections: usize, wake: BorrowedFd<'_>) -> io::Result<Epoll> {
        // SAFETY: epoll_create1 takes no pointer
        let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fd is new and owned by nobody else
        let epoll = unsafe { OwnedFd::from_raw_fd(fd) };
        let backend = Epoll {
            epoll,
            sockets: iter::repeat_with(|| None).take(connections).collect(),
            ready: vec![libc::epoll_event { events: 0, u64: 0 }; connections + 1],
        };
        // the inbox outlives the io thread, so its fd is still open here
        backend.control(libc::EPOLL_CTL_ADD, wake.as_raw_fd(), libc::EPOLLIN | libc::EPOLLET, WAKE)?;
        Ok(backend)
    }

    fn open(&mut self, connection: usize, stream: TcpStream) -> io::Result<()> {
        stream.set_nonblocking(true)?;
        self.control(libc::EPOLL_CTL_ADD, stream.as_raw_fd(), libc::EPOLLIN, connection as u64)?;
        self.sockets[connection] = Some(Socket { stream, recv: None, send: None });
        Ok(())
    }

    fn recv(&mut self, connection: usize, buf: Vec<u8>) {
        self.sockets[connection].as_mut().expect("connection is open").recv = Some(buf);
    }

    fn send(&mut self, connection: usize, buf: Vec<u8>) -> io::Result<Option<Vec<u8>>> {
        let socket = self.sockets[connection].as_mut().expect("connection is open");
        let mut written = 0;
        if write_rest(&mut socket.stream, &buf, &mut written)? {
            return Ok(Some(buf));
        }
        socket.send = Some((buf, written));
        let fd = socket.stream.as_raw_fd();
        self.control(libc::EPOLL_CTL_MOD, fd, libc::EPOLLIN | libc::EPOLLOUT, connection as u64)?;
        Ok(None)
    }

    fn close(&mut self, connection: usize) -> bool {
        // the kernel holds no buffer between calls, closing the fd removes it from epoll
        self.sockets[connection] = None;
        true
    }

    fn wait(&mut self, wait: Wait, events: &mut Vec<Event>) -> io::Result<()> {
        let timeout = match wait {
            Wait::Now => 0,
            // rounded up, or the last part of a millisecond is spent spinning
            Wait::For(timeout) => i32::try_from(timeout.as_millis() + 1).unwrap_or(i32::MAX),
            Wait::Forever => -1,
        };
        let capacity = i32::try_from(self.ready.len()).unwrap_or(i32::MAX);
        // SAFETY: ready has room for capacity events
        let count = unsafe { libc::epoll_wait(self.epoll.as_raw_fd(), self.ready.as_mut_ptr(), capacity, timeout) };
        let Ok(count) = usize::try_from(count) else {
            let err = io::Error::last_os_error();
            return if err.kind() == ErrorKind::Interrupted { Ok(()) } else { Err(err) };
        };

        for index in 0..count {
            let libc::epoll_event { events: flags, u64: data } = self.ready[index];
            let Ok(connection) = usize::try_from(data) else { continue };
            if data == WAKE {
                continue;
            }
            // EPOLLHUP and EPOLLERR come without being asked for, the read reports them
            if flags != libc::EPOLLOUT.cast_unsigned() {
                events.extend(self.readable(connection));
            }
            if flags & libc::EPOLLOUT.cast_unsigned() != 0 {
                events.extend(self.writable(connection));
            }
        }
        Ok(())
    }
}

fn read_spare(stream: &TcpStream, buf: &mut Vec<u8>) -> io::Result<usize> {
    let spare = buf.spare_capacity_mut();
    // SAFETY: spare is valid for writes of its length
    let read = unsafe { libc::recv(stream.as_raw_fd(), spare.as_mut_ptr().cast(), spare.len(), 0) };
    let read = usize::try_from(read).map_err(|_negative| io::Error::last_os_error())?;
    // SAFETY: the kernel wrote read bytes from the end of buf, within its capacity
    unsafe {
        buf.set_len(buf.len() + read);
    }
    Ok(read)
}

// true when all of buf is written
fn write_rest(stream: &mut TcpStream, buf: &[u8], written: &mut usize) -> io::Result<bool> {
    while *written < buf.len() {
        match stream.write(&buf[*written..]) {
            Ok(count) => *written += count,
            Err(err) if err.kind() == ErrorKind::WouldBlock => return Ok(false),
            Err(err) if err.kind() == ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(true)
}
