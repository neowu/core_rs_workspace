//! The io thread: one loop over all connections, plain code with no future in it.

use std::collections::VecDeque;
use std::io;
use std::iter;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::Instant;

use crate::pipelined::backend::Backend;
use crate::pipelined::backend::Event;
use crate::pipelined::backend::Wait;
use crate::pipelined::connect::Connector;
use crate::pipelined::inbox::Inbox;
use crate::pipelined::inbox::Message;
use crate::pipelined::pipeline::Command;
use crate::pipelined::pipeline::Pipeline;

const READ_BUFFER: usize = 16 * 1024;

#[derive(Clone, Copy, PartialEq)]
enum State {
    Idle,
    Connecting,
    Ready,
    Closing,
}

struct Connection {
    state: State,
    pipeline: Pipeline,
    // collects the next write, None while the backend holds it for the current one
    spare: Option<Vec<u8>>,
}

struct Driver<B> {
    backend: B,
    inbox: Arc<Inbox>,
    connector: Arc<Connector>,
    connections: Vec<Connection>,
    max_in_flight: usize,
    // commands no connection has taken yet
    backlog: VecDeque<Command>,
    next: usize,
}

// returns once the backend is set up, an error means the host does not support or allow it
pub(super) fn start<B: Backend>(
    inbox: Arc<Inbox>,
    connector: Arc<Connector>,
    connections: usize,
    max_in_flight: usize,
) -> io::Result<()> {
    let (started, result) = mpsc::channel();
    let run = move || {
        // a ring belongs to the thread that creates it
        let backend = match B::new(connections, inbox.wake_fd()) {
            Ok(backend) => backend,
            Err(err) => {
                let _result = started.send(Err(err));
                return;
            }
        };
        let _result = started.send(Ok(()));
        let idle = || Connection { state: State::Idle, pipeline: Pipeline::default(), spare: None };
        let connections = iter::repeat_with(idle).take(connections).collect();
        Driver { backend, inbox, connector, connections, max_in_flight, backlog: VecDeque::new(), next: 0 }.run();
    };
    thread::Builder::new().name("valkey-io".to_owned()).spawn(run)?;
    result.recv().expect("the io thread reports before it ends")
}

impl<B: Backend> Driver<B> {
    fn run(mut self) {
        let mut messages = Vec::new();
        let mut events = Vec::new();
        loop {
            self.inbox.take(&mut messages);
            for message in messages.drain(..) {
                match message {
                    Message::Command(command) => self.backlog.push_back(command),
                    Message::Connected(connection, result) => self.connected(connection, result),
                    Message::Stop => return,
                }
            }
            self.dispatch();
            self.flush();

            let deadline = self.deadline();
            let wait = if !self.inbox.sleep() {
                Wait::Now
            } else if let Some(deadline) = deadline {
                Wait::For(deadline.saturating_duration_since(Instant::now()))
            } else {
                Wait::Forever
            };
            self.backend.wait(wait, &mut events).expect("the backend waits with valid arguments");
            for event in events.drain(..) {
                self.handle(event);
            }
            if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
                self.expire();
            }
        }
    }

    fn dispatch(&mut self) {
        if self.backlog.is_empty() {
            return;
        }
        for connection in 0..self.connections.len() {
            if self.connections[connection].state == State::Idle {
                self.connect(connection);
            }
        }
        while !self.backlog.is_empty()
            && let Some(connection) = self.available()
            && let Some(command) = self.backlog.pop_front()
        {
            // the caller is gone and nothing is sent yet, so nothing needs to be
            if !command.reply.is_closed() {
                self.connections[connection].pipeline.push(command);
            }
        }
    }

    // round robin over the connections with room
    fn available(&mut self) -> Option<usize> {
        let count = self.connections.len();
        for offset in 0..count {
            let index = (self.next + offset) % count;
            let connection = &self.connections[index];
            if connection.state == State::Ready && connection.pipeline.in_flight() < self.max_in_flight {
                self.next = index + 1;
                return Some(index);
            }
        }
        None
    }

    fn connect(&mut self, connection: usize) {
        self.connections[connection].state = State::Connecting;
        let connector = Arc::clone(&self.connector);
        let inbox = Arc::clone(&self.inbox);
        thread::Builder::new()
            .name("valkey-connect".to_owned())
            .spawn(move || inbox.push(Message::Connected(connection, connector.connect())))
            .expect("failed to start thread");
    }

    fn connected(&mut self, index: usize, result: Result<TcpStream, String>) {
        let opened = result.and_then(|stream| self.backend.open(index, stream).map_err(|err| err.to_string()));
        if let Err(message) = opened {
            self.connections[index].state = State::Idle;
            // the others may still serve the backlog
            if self.connections.iter().all(|connection| matches!(connection.state, State::Idle | State::Closing)) {
                self.backlog.drain(..).for_each(|command| command.fail(&message));
            }
            return;
        }
        let connection = &mut self.connections[index];
        connection.state = State::Ready;
        connection.spare = Some(Vec::new());
        // always reading, so a close by the server is seen at once, idle or not
        self.backend.recv(index, Vec::with_capacity(READ_BUFFER));
    }

    fn flush(&mut self) {
        for index in 0..self.connections.len() {
            let connection = &mut self.connections[index];
            if !connection.pipeline.has_output() {
                continue;
            }
            let Some(spare) = connection.spare.take() else { continue };
            let output = connection.pipeline.take_output(spare);
            match self.backend.send(index, output) {
                Ok(Some(buf)) => self.sent(index, buf),
                Ok(None) => {}
                Err(err) => self.close(index, &format!("failed to call valkey, error={err}")),
            }
        }
    }

    fn sent(&mut self, index: usize, mut buf: Vec<u8>) {
        buf.clear();
        self.connections[index].spare = Some(buf);
    }

    fn handle(&mut self, event: Event) {
        match event {
            Event::Received { connection, buf, result } => {
                if let Err(message) = self.received(connection, buf, result) {
                    self.close(connection, &message);
                }
            }
            Event::Sent { connection, buf, result: Ok(()) } => self.sent(connection, buf),
            Event::Sent { connection, result: Err(err), .. } => {
                self.close(connection, &format!("failed to call valkey, error={err}"));
            }
            Event::Closed { connection } => self.connections[connection].state = State::Idle,
        }
    }

    fn received(&mut self, index: usize, mut buf: Vec<u8>, result: io::Result<usize>) -> Result<(), String> {
        let read = result.map_err(|err| format!("failed to call valkey, error={err}"))?;
        if read == 0 {
            return Err("connection closed by server".to_owned());
        }
        self.connections[index].pipeline.receive(&mut buf).map_err(|err| err.message)?;
        buf.reserve(READ_BUFFER);
        self.backend.recv(index, buf);
        Ok(())
    }

    // fails every command on the connection, the next command opens it again
    fn close(&mut self, index: usize, message: &str) {
        let connection = &mut self.connections[index];
        // a failed send and the end of stream it causes may come in the same batch
        if connection.state != State::Ready {
            return;
        }
        connection.pipeline.fail(message);
        connection.state = if self.backend.close(index) { State::Idle } else { State::Closing };
    }

    fn deadline(&self) -> Option<Instant> {
        let in_flight = self.connections.iter().filter_map(|connection| connection.pipeline.deadline());
        in_flight.chain(self.backlog.front().map(|command| command.deadline)).min()
    }

    // a late reply holds back all replies behind it, so the connection is closed
    fn expire(&mut self) {
        let now = Instant::now();
        for index in 0..self.connections.len() {
            if self.connections[index].pipeline.deadline().is_some_and(|deadline| deadline <= now) {
                self.close(index, "command timed out");
            }
        }
        while let Some(command) = self.backlog.pop_front_if(|command| command.deadline <= now) {
            command.fail("command timed out, no connection available");
        }
    }
}

impl<B> Drop for Driver<B> {
    // also when the thread panics: callers get an error instead of waiting for a thread that is gone
    fn drop(&mut self) {
        self.inbox.close();
    }
}
