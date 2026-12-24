//! One connection's protocol state: commands in, bytes out, bytes in, replies out. No socket and no `async`, so
//! every io backend shares it.

use std::collections::VecDeque;
use std::mem;
use std::time::Instant;

use framework::exception;
use framework::exception::Exception;
use tokio::sync::oneshot;

use crate::error_code::VALKEY_ERROR;
use crate::resp;
use crate::resp::Value;

pub(super) type Reply = Result<Value, Exception>;

pub(super) struct Command {
    pub(super) request: Vec<u8>,
    pub(super) reply: oneshot::Sender<Reply>,
    pub(super) deadline: Instant,
}

impl Command {
    // the caller may be gone, nobody reads the reply then
    pub(super) fn fail(self, message: &str) {
        let _result = self.reply.send(Err(error(message)));
    }
}

struct Waiting {
    reply: oneshot::Sender<Reply>,
    deadline: Instant,
}

#[derive(Default)]
pub(super) struct Pipeline {
    output: Vec<u8>,
    // valkey replies in the order of the commands, the oldest one gets the next reply
    waiting: VecDeque<Waiting>,
}

impl Pipeline {
    pub(super) fn push(&mut self, command: Command) {
        self.output.extend_from_slice(&command.request);
        self.waiting.push_back(Waiting { reply: command.reply, deadline: command.deadline });
    }

    pub(super) const fn has_output(&self) -> bool {
        !self.output.is_empty()
    }

    // everything pushed since the last call is one write, spare is an empty buffer to collect the next one
    pub(super) const fn take_output(&mut self, spare: Vec<u8>) -> Vec<u8> {
        mem::replace(&mut self.output, spare)
    }

    pub(super) fn in_flight(&self) -> usize {
        self.waiting.len()
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.waiting.front().map(|waiting| waiting.deadline)
    }

    // answers a caller for every complete reply in input, a partial one stays for the next call
    pub(super) fn receive(&mut self, input: &mut Vec<u8>) -> Result<(), Exception> {
        let mut consumed = 0;
        while consumed < input.len()
            && let Some((value, len)) = resp::parse(&input[consumed..])?
        {
            consumed += len;
            let Some(waiting) = self.waiting.pop_front() else {
                return Err(exception!(code = VALKEY_ERROR, "unexpected data after reply"));
            };
            // a caller that is gone (timeout, select!) only loses its reply, the connection stays in sync
            let _result = waiting.reply.send(Ok(value));
        }
        input.drain(..consumed);
        Ok(())
    }

    // the connection is gone, and with it the replies on the way
    pub(super) fn fail(&mut self, message: &str) {
        self.output.clear();
        for waiting in self.waiting.drain(..) {
            let _result = waiting.reply.send(Err(error(message)));
        }
    }
}

fn error(message: &str) -> Exception {
    exception!(code = VALKEY_ERROR, "{message}")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;
    use std::time::Instant;

    use tokio::sync::oneshot;
    use tokio::sync::oneshot::Receiver;
    use tokio::sync::oneshot::error::TryRecvError;

    use super::Command;
    use super::Pipeline;
    use super::Reply;
    use crate::resp::Value;

    fn push(pipeline: &mut Pipeline, request: &str) -> Receiver<Reply> {
        let (reply, receiver) = oneshot::channel();
        let deadline = Instant::now() + Duration::from_secs(1);
        pipeline.push(Command { request: request.as_bytes().to_vec(), reply, deadline });
        receiver
    }

    #[test]
    fn commands_leave_as_one_write() {
        let mut pipeline = Pipeline::default();
        let _first = push(&mut pipeline, "a");
        let _second = push(&mut pipeline, "b");

        assert!(pipeline.has_output());
        assert_eq!(pipeline.take_output(Vec::new()), b"ab");
        assert!(!pipeline.has_output());
        assert_eq!(pipeline.in_flight(), 2);
    }

    #[test]
    fn replies_match_commands_in_order() {
        let mut pipeline = Pipeline::default();
        let mut first = push(&mut pipeline, "a");
        let mut second = push(&mut pipeline, "b");

        // the second reply arrives in two parts
        let mut input = b":1\r\n$3\r\nab".to_vec();
        pipeline.receive(&mut input).unwrap();
        assert_eq!(first.try_recv().unwrap().unwrap(), Value::Integer(1));
        assert_eq!(second.try_recv().unwrap_err(), TryRecvError::Empty);
        assert_eq!(input, b"$3\r\nab");

        input.extend_from_slice(b"c\r\n");
        pipeline.receive(&mut input).unwrap();
        assert_eq!(second.try_recv().unwrap().unwrap(), Value::String(b"abc".to_vec()));
        assert_eq!(input, b"");
        assert_eq!(pipeline.in_flight(), 0);
    }

    #[test]
    fn dropped_caller_does_not_shift_replies() {
        let mut pipeline = Pipeline::default();
        let first = push(&mut pipeline, "a");
        let mut second = push(&mut pipeline, "b");
        drop(first);

        pipeline.receive(&mut b":1\r\n:2\r\n".to_vec()).unwrap();
        assert_eq!(second.try_recv().unwrap().unwrap(), Value::Integer(2));
    }

    #[test]
    fn unsolicited_data_is_an_error() {
        let mut pipeline = Pipeline::default();
        let error = pipeline.receive(&mut b":1\r\n".to_vec()).unwrap_err();
        assert_eq!(error.message, "unexpected data after reply");
    }

    #[test]
    fn fail_answers_every_caller() {
        let mut pipeline = Pipeline::default();
        let mut first = push(&mut pipeline, "a");
        let mut second = push(&mut pipeline, "b");

        pipeline.fail("connection closed");
        assert_eq!(first.try_recv().unwrap().unwrap_err().message, "connection closed");
        assert_eq!(second.try_recv().unwrap().unwrap_err().message, "connection closed");
        assert!(!pipeline.has_output());
        assert_eq!(pipeline.deadline(), None);
    }
}
