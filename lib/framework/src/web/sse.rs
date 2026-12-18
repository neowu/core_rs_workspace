use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use http_body::Frame;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio::time::Interval;
use tokio::time::MissedTickBehavior;
use tokio::time::interval_at;
use tokio_util::sync::CancellationToken;
use tokio_util::sync::WaitForCancellationFutureOwned;

use crate::context;
use crate::exception::Exception;
use crate::http::Event;
use crate::log;
use crate::metrics::Counter;
use crate::stats;
use crate::web::catch_panic;

// below common LB idle timeouts (ALB / nginx 60s)
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const BUFFER_SIZE: usize = 16;

/// `data` is split into one `data:` line per line, CR / LF / CRLF, a trailing line break keeps an empty line.
/// Panics if `id` contains CR, LF or NUL, or `event_type` contains CR or LF.
fn encode(event: &Event) -> Bytes {
    let mut value = String::with_capacity(event.data.len() + 16);
    if let Some(id) = &event.id {
        assert!(!id.contains(['\r', '\n', '\0']), "invalid sse event id, id={id:?}");
        value.push_str("id: ");
        value.push_str(id);
        value.push('\n');
    }
    if let Some(event_type) = &event.event_type {
        assert!(!event_type.contains(['\r', '\n']), "invalid sse event type, type={event_type:?}");
        value.push_str("event: ");
        value.push_str(event_type);
        value.push('\n');
    }
    let mut rest = event.data.as_str();
    loop {
        let end = rest.find(['\r', '\n']);
        value.push_str("data: ");
        value.push_str(&rest[..end.unwrap_or(rest.len())]);
        value.push('\n');
        let Some(end) = end else { break };
        let separator = if rest[end..].starts_with("\r\n") { 2 } else { 1 };
        rest = &rest[end + separator..];
    }
    log!("[sse] {value:?}");
    value.push('\n');
    Bytes::from(value)
}

/// Sends events to one SSE stream, clones can be kept to broadcast, see `Response::sse`.
#[derive(Clone)]
pub struct SseChannel {
    sender: mpsc::Sender<Bytes>,
    written: Arc<Written>,
}

impl SseChannel {
    /// Waits for buffer space, returns `false` if the stream is closed (client disconnected or server shutdown).
    // lint: expect(unused_pub) api for other workspaces
    pub async fn send(&self, event: &Event) -> bool {
        let Ok(permit) = self.sender.reserve().await else { return false };
        self.write(permit, event);
        true
    }

    /// Returns `false` if the buffer is full or the stream is closed, for broadcasting without waiting on slow clients.
    // lint: expect(unused_pub) api for other workspaces
    pub fn try_send(&self, event: &Event) -> bool {
        let Ok(permit) = self.sender.try_reserve() else { return false };
        self.write(permit, event);
        true
    }

    // encodes and logs only once the event is accepted by the buffer
    fn write(&self, permit: mpsc::Permit<'_, Bytes>, event: &Event) {
        let bytes = encode(event);
        self.written.add(bytes.len());
        permit.send(bytes);
    }

    /// Completes when the stream is closed.
    // lint: expect(unused_pub) api for other workspaces
    pub async fn closed(&self) {
        self.sender.closed().await;
    }

    // lint: expect(unused_pub) api for other workspaces
    pub fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }
}

#[derive(Default)]
struct Written {
    events: AtomicU64,
    bytes: AtomicU64,
}

impl Written {
    fn add(&self, length: usize) {
        self.events.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(length as u64, Ordering::Relaxed);
    }
}

struct SseContext {
    route: Option<(&'static str, &'static str)>,
    stream: CancellationToken,
    shutdown: CancellationToken,
    counter: Arc<Counter>,
}

pub(crate) struct SseBody {
    receiver: mpsc::Receiver<Bytes>,
    keepalive: Interval,
    shutdown: Option<Pin<Box<WaitForCancellationFutureOwned>>>,
    // cancelled when the handler finishes or the body is dropped
    stream: CancellationToken,
    stream_closed: Pin<Box<WaitForCancellationFutureOwned>>,
    closed: bool,
    route: Option<(&'static str, &'static str)>,
    spawn: Option<Box<dyn FnOnce(SseContext) + Send>>,
}

impl SseBody {
    pub(crate) fn new<F, Fut>(handler: F) -> SseBody
    where
        F: FnOnce(SseChannel) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), Exception>> + Send + 'static,
    {
        let (sender, receiver) = mpsc::channel(BUFFER_SIZE);
        let mut keepalive = interval_at(Instant::now() + KEEPALIVE_INTERVAL, KEEPALIVE_INTERVAL);
        keepalive.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let stream = CancellationToken::new();
        let channel = SseChannel { sender, written: Arc::default() };
        // Capture the http action id now, spawn only after the server accepts the body.
        let ref_ids = log::current_action_id().map(|id| vec![id.as_str().to_owned()]);
        let spawn = Box::new(move |context| {
            tokio::spawn(log::action("sse", ref_ids, run(context, channel, handler)));
        });
        SseBody {
            receiver,
            keepalive,
            shutdown: None,
            stream_closed: Box::pin(stream.clone().cancelled_owned()),
            stream,
            closed: false,
            route: None,
            spawn: Some(spawn),
        }
    }

    pub(crate) const fn route(&mut self, path: &'static str, name: &'static str) {
        self.route = Some((path, name));
    }

    /// Spawns the handler as the `sse` action, it is dropped once the stream closes.
    pub(crate) fn start(&mut self, shutdown: &CancellationToken, counter: &Arc<Counter>) {
        let Some(spawn) = self.spawn.take() else { return };
        self.shutdown = Some(Box::pin(shutdown.clone().cancelled_owned()));
        spawn(SseContext {
            route: self.route,
            stream: self.stream.clone(),
            shutdown: shutdown.clone(),
            counter: Arc::clone(counter),
        });
    }

    pub(crate) fn poll_frame(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        if self.closed {
            return Poll::Ready(None);
        }
        if let Some(shutdown) = &mut self.shutdown
            && shutdown.as_mut().poll(cx).is_ready()
        {
            // sse data is not critical, close on shutdown, the jittered retry spreads client reconnects
            self.closed = true;
            self.receiver.close();
            let retry = 1000 + rand::random::<u16>() % 4000;
            return Poll::Ready(Some(Ok(Frame::data(Bytes::from(format!("retry: {retry}\n\n"))))));
        }
        match self.receiver.poll_recv(cx) {
            Poll::Ready(Some(bytes)) => {
                self.keepalive.reset();
                return Poll::Ready(Some(Ok(Frame::data(bytes))));
            }
            Poll::Ready(None) => {
                self.closed = true;
                return Poll::Ready(None);
            }
            Poll::Pending => {}
        }
        // the handler finished, queued events are sent above, channel clones kept elsewhere don't hold the stream
        if self.stream_closed.as_mut().poll(cx).is_ready() {
            self.closed = true;
            return Poll::Ready(None);
        }
        if self.keepalive.poll_tick(cx).is_ready() {
            return Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b":\n\n")))));
        }
        Poll::Pending
    }

    pub(crate) const fn is_end_stream(&self) -> bool {
        self.closed
    }
}

impl Drop for SseBody {
    fn drop(&mut self) {
        self.stream.cancel();
    }
}

async fn run<F, Fut>(context: SseContext, channel: SseChannel, handler: F) -> Result<(), Exception>
where
    F: FnOnce(SseChannel) -> Fut,
    Fut: Future<Output = Result<(), Exception>>,
{
    if let Some((path, name)) = context.route {
        context!(path = path, fn = name);
    }
    let _active = context.counter.increase();
    let written = Arc::clone(&channel.written);
    let result = tokio::select! {
        biased;
        result = catch_panic(handler(channel)) => result,
        () = context.stream.cancelled() => Ok(()),
        // also when hyper stops polling the body, e.g. a client not reading on h2 flow control
        () = context.shutdown.cancelled() => Ok(()),
    };
    context.stream.cancel();
    stats!(
        sse_write_events = written.events.load(Ordering::Relaxed),
        sse_write_bytes = written.bytes.load(Ordering::Relaxed)
    );
    result
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::future::poll_fn;

    use tokio::sync::oneshot;

    use super::*;

    fn text(event: &Event) -> String {
        String::from_utf8(encode(event).to_vec()).unwrap()
    }

    async fn next(body: &mut SseBody) -> Option<Bytes> {
        poll_fn(|cx| body.poll_frame(cx)).await.map(|frame| frame.unwrap().into_data().unwrap())
    }

    #[test]
    fn event() {
        assert_eq!(text(&Event::new("hello".to_owned())), "data: hello\n\n");
        assert_eq!(text(&Event::new(String::new())), "data: \n\n");
        assert_eq!(text(&Event::new("a\nb\r\nc\rd\n".to_owned())), "data: a\ndata: b\ndata: c\ndata: d\ndata: \n\n");
        assert_eq!(text(&Event::new("a\r".to_owned())), "data: a\ndata: \n\n");
        assert_eq!(text(&Event::new("\r".to_owned())), "data: \ndata: \n\n");
        assert_eq!(text(&Event::new("a\r\r\nb\n\rc".to_owned())), "data: a\ndata: \ndata: b\ndata: \ndata: c\n\n");
        let event = Event { id: Some("1".to_owned()), event_type: Some("update".to_owned()), data: "x".to_owned() };
        assert_eq!(text(&event), "id: 1\nevent: update\ndata: x\n\n");
        assert_eq!(text(&Event::json(&vec!["a"]).unwrap()), "data: [\"a\"]\n\n");
    }

    #[test]
    #[should_panic(expected = "invalid sse event id")]
    fn invalid_id() {
        text(&Event { id: Some("1\n2".to_owned()), event_type: None, data: "x".to_owned() });
    }

    #[tokio::test]
    async fn shutdown() {
        let (closed_sender, closed) = oneshot::channel::<()>();
        let mut body = SseBody::new(|channel| async move {
            channel.send(&Event::new("a".to_owned())).await;
            // dropped with the handler when the stream closes
            let _closed_sender = closed_sender;
            pending::<()>().await;
            Ok(())
        });
        let shutdown = CancellationToken::new();
        let counter = Arc::new(Counter::default());
        body.start(&shutdown, &counter);
        assert_eq!(next(&mut body).await.unwrap(), "data: a\n\n");

        shutdown.cancel();
        // dropped without polling the body, e.g. a stalled client
        assert!(closed.await.is_err());
        assert!(next(&mut body).await.unwrap().starts_with(b"retry: "));
        assert!(next(&mut body).await.is_none());
        assert!(body.is_end_stream());
        assert_eq!(counter.max(), 1);
    }

    #[tokio::test]
    async fn buffer_full() {
        let (sender, receiver) = mpsc::channel(BUFFER_SIZE);
        let channel = SseChannel { sender, written: Arc::default() };
        for _ in 0..BUFFER_SIZE {
            assert!(channel.try_send(&Event::new("a".to_owned())));
        }
        assert!(!channel.try_send(&Event::new("a".to_owned())));
        assert_eq!(channel.written.events.load(Ordering::Relaxed), BUFFER_SIZE as u64);

        drop(receiver);
        assert!(!channel.send(&Event::new("a".to_owned())).await);
    }

    #[tokio::test]
    async fn handler_finished() {
        let (clone_sender, clone) = oneshot::channel();
        let mut body = SseBody::new(|channel| async move {
            channel.send(&Event::new("a".to_owned())).await;
            // a clone kept elsewhere doesn't hold the stream open
            let _sent = clone_sender.send(channel.clone());
            Ok(())
        });
        body.start(&CancellationToken::new(), &Arc::new(Counter::default()));
        assert_eq!(next(&mut body).await.unwrap(), "data: a\n\n");
        assert!(next(&mut body).await.is_none());
        assert!(!clone.await.unwrap().is_closed());
    }

    #[tokio::test]
    async fn handler_starts_in_sse_action() {
        let (sender, receiver) = oneshot::channel();
        let mut body = SseBody::new(move |_channel| {
            let action = log::current_action_id();
            async move {
                sender.send((action, log::current_action_id())).unwrap();
                Ok(())
            }
        });
        body.start(&CancellationToken::new(), &Arc::new(Counter::default()));
        let (created, polled) = receiver.await.unwrap();
        assert!(created.is_some());
        assert_eq!(created, polled);
    }

    #[tokio::test]
    async fn not_started() {
        // HEAD drops the body before start, even constructing the handler future would be too early.
        let (sender, receiver) = oneshot::channel();
        let body = SseBody::new(move |_channel| {
            sender.send(()).unwrap();
            async { Ok(()) }
        });
        drop(body);
        assert!(receiver.await.is_err());
    }
}
