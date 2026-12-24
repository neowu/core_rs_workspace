//! Callers to io thread. The io thread is woken through an eventfd, and only when it sleeps.

use std::fs::File;
use std::io::Write as _;
use std::mem;
use std::net::TcpStream;
use std::os::fd::AsFd as _;
use std::os::fd::BorrowedFd;
use std::os::fd::FromRawFd as _;
use std::sync::Mutex;

use crate::pipelined::pipeline::Command;

pub(super) enum Message {
    Command(Command),
    // from a connect thread, the error is a message for the callers
    Connected(usize, Result<TcpStream, String>),
    Stop,
}

#[derive(Default)]
struct State {
    messages: Vec<Message>,
    sleeping: bool,
    closed: bool,
}

pub(super) struct Inbox {
    state: Mutex<State>,
    wake: File,
}

impl Inbox {
    pub(super) fn new() -> Inbox {
        // SAFETY: eventfd takes no pointer, a valid result is a new fd owned by nobody else
        let wake = unsafe {
            let fd = libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK);
            assert!(fd >= 0, "failed to create eventfd");
            File::from_raw_fd(fd)
        };
        Inbox { state: Mutex::new(State::default()), wake }
    }

    // readable, edge triggered, when a message arrives while the io thread sleeps; the count is never read
    pub(super) fn wake_fd(&self) -> BorrowedFd<'_> {
        self.wake.as_fd()
    }

    pub(super) fn push(&self, message: Message) {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            // dropping a command tells its caller
            return;
        }
        state.messages.push(message);
        let sleeping = mem::replace(&mut state.sleeping, false);
        drop(state);

        if sleeping {
            #[expect(clippy::host_endian_bytes, reason = "an eventfd takes a number of the host")]
            let count = 1_u64.to_ne_bytes();
            (&self.wake).write_all(&count).expect("write to eventfd never fails");
        }
    }

    // the io thread is awake from here to sleep(), messages is the empty buffer callers fill next
    pub(super) fn take(&self, messages: &mut Vec<Message>) {
        let mut state = self.state.lock().unwrap();
        state.sleeping = false;
        mem::swap(&mut state.messages, messages);
    }

    // false if messages arrived since take()
    pub(super) fn sleep(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        state.sleeping = state.messages.is_empty();
        state.sleeping
    }

    pub(super) fn close(&self) {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        state.messages.clear();
    }
}
