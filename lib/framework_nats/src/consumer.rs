use std::time::Duration;

use async_nats::HeaderName;
use async_nats::HeaderValue;
use async_nats::jetstream;
use framework::exception;
use framework::exception::Exception;
use framework::json::from_json;
use framework::log;
use framework::stats;
use framework::time::DateTime;
use framework::validate::Validator;
use framework::warn;
use serde::de::DeserializeOwned;

use crate::error_code::NATS_INVALID_MESSAGE;
use crate::error_code::NATS_LONG_CONSUMER_LAG;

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

// a message older than this when its handler starts is a warning, the consumer is falling behind
const LONG_CONSUMER_LAG_THRESHOLD: Duration = Duration::from_secs(30);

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

// lag is the age of the message when its handler starts
fn check_lag(timestamp: Option<DateTime>) {
    let Some(timestamp) = timestamp else { return };
    log!("[message] timestamp={}", timestamp.to_rfc3339());
    let lag = DateTime::now() - timestamp;
    if lag.is_positive() {
        stats!(nats_consumer_lag = lag.as_nanos());
        if lag.as_nanos().cast_unsigned() > LONG_CONSUMER_LAG_THRESHOLD.as_nanos() {
            warn!(error_code = NATS_LONG_CONSUMER_LAG, "consumer lag is too long, lag={lag:?}");
        }
    }
}
