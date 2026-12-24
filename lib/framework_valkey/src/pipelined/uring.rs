//! io_uring: queues reads and writes for all connections, then submits them and waits with one syscall.

use std::io;
use std::io::ErrorKind;
use std::iter;
use std::net::Shutdown;
use std::net::TcpStream;
use std::os::fd::AsRawFd as _;
use std::os::fd::BorrowedFd;
use std::os::fd::OwnedFd;

use io_uring::IoUring;
use io_uring::cqueue;
use io_uring::opcode;
use io_uring::squeue;
use io_uring::types::Fd;
use io_uring::types::SubmitArgs;
use io_uring::types::Timespec;

use crate::pipelined::backend::Backend;
use crate::pipelined::backend::Event;
use crate::pipelined::backend::Wait;

// user_data of an operation is connection * 2 + direction, the wake up poll has no connection
const RECV: u64 = 0;
const SEND: u64 = 1;
const WAKE: u64 = u64::MAX;

struct Send {
    buf: Vec<u8>,
    written: usize,
}

// owns the socket and the buffers while the kernel works with them
#[derive(Default)]
struct Socket {
    stream: Option<TcpStream>,
    recv: Option<Vec<u8>>,
    send: Option<Send>,
    closing: bool,
}

pub(super) struct Uring {
    ring: IoUring,
    sockets: Vec<Socket>,
    wake: OwnedFd,
}

impl Uring {
    fn push(&mut self, entry: &squeue::Entry) {
        // SAFETY: the entry points into a buffer in `sockets`, which stays there until its completion is read, drop
        // included; the socket and the wake fd live as long. The buffer is not resized or touched in between
        let result = unsafe { self.ring.submission().push(entry) };
        result.expect("the ring has room for every operation of every connection");
    }

    fn push_wake(&mut self) {
        let entry = opcode::PollAdd::new(Fd(self.wake.as_raw_fd()), libc::POLLIN as u32).multi(true).build();
        self.push(&entry.user_data(WAKE));
    }

    fn push_send(&mut self, connection: usize) {
        let socket = &self.sockets[connection];
        let send = socket.send.as_ref().expect("send is set before it is pushed");
        let rest = &send.buf[send.written..];
        let entry = opcode::Send::new(socket.fd(), rest.as_ptr(), length(rest.len())).flags(libc::MSG_NOSIGNAL);
        self.push(&entry.build().user_data(connection as u64 * 2 + SEND));
    }

    fn next_completion(&mut self) -> Option<cqueue::Entry> {
        self.ring.completion().next()
    }

    fn complete(&mut self, entry: &cqueue::Entry) -> Option<Event> {
        if entry.user_data() == WAKE {
            // the kernel ends a multishot poll if it cannot post a completion
            if !cqueue::more(entry.flags()) {
                self.push_wake();
            }
            return None;
        }

        let connection = usize::try_from(entry.user_data() / 2).expect("user_data is made from an usize");
        let result = usize::try_from(entry.result()).map_err(|_negative| io::Error::from_raw_os_error(-entry.result()));
        let event = if entry.user_data() % 2 == RECV {
            Some(self.complete_recv(connection, result))
        } else {
            self.complete_send(connection, result)
        };

        let socket = &mut self.sockets[connection];
        if !socket.closing {
            return event;
        }
        socket.release().then_some(Event::Closed { connection })
    }

    fn complete_recv(&mut self, connection: usize, result: io::Result<usize>) -> Event {
        let mut buf = self.sockets[connection].recv.take().expect("a recv completes once");
        if let Ok(read) = result {
            // SAFETY: the kernel wrote read bytes from the end of buf, within its capacity
            unsafe {
                buf.set_len(buf.len() + read);
            }
        }
        Event::Received { connection, buf, result }
    }

    fn complete_send(&mut self, connection: usize, result: io::Result<usize>) -> Option<Event> {
        let mut send = self.sockets[connection].send.take().expect("a send completes once");
        let result = match result {
            Ok(written) => {
                send.written += written;
                if send.written < send.buf.len() && !self.sockets[connection].closing {
                    self.sockets[connection].send = Some(send);
                    self.push_send(connection);
                    return None;
                }
                Ok(())
            }
            Err(err) => Err(err),
        };
        Some(Event::Sent { connection, buf: send.buf, result })
    }
}

impl Backend for Uring {
    fn new(connections: usize, wake: BorrowedFd<'_>) -> io::Result<Uring> {
        let entries = u32::try_from(connections * 2 + 1).map_err(|err| io::Error::new(ErrorKind::InvalidInput, err))?;
        // completions are processed only inside our own wait, no interrupt of the io thread; needs linux 6.1
        let ring =
            IoUring::builder().setup_single_issuer().setup_defer_taskrun().setup_taskrun_flag().build(entries)?;
        let sockets = iter::repeat_with(Socket::default).take(connections).collect();
        let mut uring = Uring { ring, sockets, wake: wake.try_clone_to_owned()? };
        uring.push_wake();
        Ok(uring)
    }

    fn open(&mut self, connection: usize, stream: TcpStream) -> io::Result<()> {
        self.sockets[connection].stream = Some(stream);
        Ok(())
    }

    fn recv(&mut self, connection: usize, mut buf: Vec<u8>) {
        let socket = &mut self.sockets[connection];
        assert!(socket.recv.is_none(), "one recv per connection at a time");
        let spare = buf.spare_capacity_mut();
        let entry = opcode::Recv::new(socket.fd(), spare.as_mut_ptr().cast(), length(spare.len()));
        // moving the Vec does not move its heap buffer
        socket.recv = Some(buf);
        self.push(&entry.build().user_data(connection as u64 * 2 + RECV));
    }

    fn send(&mut self, connection: usize, buf: Vec<u8>) -> io::Result<Option<Vec<u8>>> {
        let socket = &mut self.sockets[connection];
        assert!(socket.send.is_none(), "one send per connection at a time");
        socket.send = Some(Send { buf, written: 0 });
        self.push_send(connection);
        Ok(None)
    }

    fn close(&mut self, connection: usize) -> bool {
        self.sockets[connection].shutdown();
        self.sockets[connection].release()
    }

    fn wait(&mut self, wait: Wait, events: &mut Vec<Event>) -> io::Result<()> {
        let submitter = self.ring.submitter();
        let result = match wait {
            Wait::Now => submitter.submit(),
            Wait::For(timeout) => submitter.submit_with_args(1, &SubmitArgs::new().timespec(&Timespec::from(timeout))),
            Wait::Forever => submitter.submit_and_wait(1),
        };
        if let Err(err) = result
            && !matches!(err.raw_os_error(), Some(libc::ETIME | libc::EINTR | libc::EBUSY))
        {
            return Err(err);
        }

        while let Some(entry) = self.next_completion() {
            events.extend(self.complete(&entry));
        }
        Ok(())
    }
}

impl Drop for Uring {
    // closing a ring does not wait for its operations, the kernel could write to a freed buffer
    fn drop(&mut self) {
        for socket in &mut self.sockets {
            socket.shutdown();
            socket.release();
        }
        let mut events = Vec::new();
        while self.sockets.iter().any(|socket| socket.stream.is_some()) {
            self.wait(Wait::Forever, &mut events).expect("the kernel must return its buffers");
        }
    }
}

impl Socket {
    fn fd(&self) -> Fd {
        Fd(self.stream.as_ref().expect("connection is open").as_raw_fd())
    }

    // completes a pending recv with end of stream, and a pending send with an error
    fn shutdown(&mut self) {
        self.closing = true;
        if let Some(stream) = &self.stream {
            // fails if the peer closed first, which completes them too
            let _result = stream.shutdown(Shutdown::Both);
        }
    }

    // closes the fd when no operation uses it
    fn release(&mut self) -> bool {
        let released = self.recv.is_none() && self.send.is_none();
        if released {
            self.stream = None;
            self.closing = false;
        }
        released
    }
}

fn length(len: usize) -> u32 {
    // a longer send continues when this part completes
    u32::try_from(len).unwrap_or(u32::MAX)
}
