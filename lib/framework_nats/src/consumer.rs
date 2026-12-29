use std::time::Duration;

use framework::console;
use framework::exception;
use framework::exception::Exception;
use framework::json::from_json;
use framework::log;
use framework::stats;
use framework::time::DateTime;
use framework::validate::Validator;
use framework::warn;
use serde::de::DeserializeOwned;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use crate::client::Client;
use crate::error_code::NATS_INVALID_MESSAGE;
use crate::error_code::NATS_LONG_CONSUMER_LAG;
use crate::protocol::Message;

mod acker;
mod batch;
mod puller;
mod single;

pub use batch::BatchConsumer;
pub use batch::BatchConsumerConfig;
pub use single::Consumer;
pub use single::ConsumerConfig;

// a message older than this when its handler starts is a warning, the consumer is falling behind
const LONG_CONSUMER_LAG_THRESHOLD: Duration = Duration::from_secs(30);

const RETRY_INTERVAL: Duration = Duration::from_secs(5);

// until the server has it or shutdown, the server may not be up yet, or the stream is not created yet
async fn create_consumer(
    client: &Client,
    stream: &str,
    durable: &str,
    subjects: &[&str],
    ack: bool,
    shutdown_signal: &CancellationToken,
) {
    let create = async {
        while let Err(error) = client.create_or_update_consumer(stream, durable, subjects, ack).await {
            console!("ERROR failed to create consumer, retry, stream={stream}, name={durable}, error={error}");
            sleep(RETRY_INTERVAL).await;
        }
    };
    shutdown_signal.run_until_cancelled(create).await;
}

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

// lag is the age of the message when its handler starts
fn check_lag(message: &Message) {
    let Some(timestamp) = message.timestamp() else { return };
    log!("[message] timestamp={}", timestamp.to_rfc3339());
    let lag = DateTime::now() - timestamp;
    if lag.is_positive() {
        stats!(nats_consumer_lag = lag.as_nanos());
        if lag.as_nanos().cast_unsigned() > LONG_CONSUMER_LAG_THRESHOLD.as_nanos() {
            warn!(error_code = NATS_LONG_CONSUMER_LAG, "consumer lag is too long, lag={lag:?}");
        }
    }
}
