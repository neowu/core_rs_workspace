use async_nats::HeaderName;
use async_nats::HeaderValue;
use async_nats::jetstream;
use framework::exception;
use framework::exception::Exception;
use framework::json::from_json;
use framework::time::DateTime;
use framework::validate::Validator;
use serde::de::DeserializeOwned;

use crate::error_code::NATS_INVALID_MESSAGE;

mod batch;
mod single;

pub use batch::BatchConsumer;
pub use batch::BatchConsumerConfig;
pub use single::Consumer;
pub use single::ConsumerConfig;

// decoded message handed to call-site handlers; the framework works with the raw jetstream message.
pub struct Message<T> {
    // lint: expect(unused_pub) api for other workspaces
    pub subject: String,
    pub payload: T,
}

// the framework bounds in-flight messages itself, the server must not throttle below that.
const UNLIMITED: i64 = -1;

// an invalid message is skipped as an undecodable one
fn decode<M>(payload: &str) -> Result<M, Exception>
where
    M: DeserializeOwned + Validator,
{
    let message: M = from_json(payload)
        .map_err(|e| exception!(code = NATS_INVALID_MESSAGE, source = e, "failed to decode message"))?;
    message.validate().map_err(|e| exception!(code = NATS_INVALID_MESSAGE, source = e, "invalid message"))?;
    Ok(message)
}

// ref_id and client headers are set and consumed by the framework only.
fn header(raw: &jetstream::Message, name: HeaderName) -> Option<&str> {
    raw.headers.as_ref()?.get(name).map(HeaderValue::as_str)
}

// info() carries the server-side publish time; best-effort, used only for lag.
fn timestamp(raw: &jetstream::Message) -> Option<DateTime> {
    let info = raw.info().ok()?;
    DateTime::from_unix_timestamp_nanos(info.published.unix_timestamp_nanos()).ok()
}
