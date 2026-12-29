use std::time::Duration;

use bytes::Bytes;
use framework::exception;
use framework::exception::Exception;
use framework::log;
use serde::Deserialize;
use serde::Serialize;
use serde::Serializer;
use serde::de::DeserializeOwned;

use crate::client::Client;
use crate::error_code::NATS_ERROR;

// error codes of the server, see https://github.com/nats-io/nats-server/blob/main/server/errors.json
const STREAM_NOT_FOUND: u32 = 10059;
const CONSUMER_NOT_FOUND: u32 = 10014;

/// Files on disk, deleted by age only. What is not listed here is the default of the server.
#[derive(Serialize)]
pub struct StreamConfig {
    pub name: &'static str,
    pub subjects: Vec<&'static str>,
    /// Zero keeps messages forever.
    #[serde(serialize_with = "nanos")]
    pub max_age: Duration,
    /// Servers that store the stream, 1 loses it with its server.
    #[serde(rename = "num_replicas")]
    pub replicas: usize,
}

impl Default for StreamConfig {
    fn default() -> StreamConfig {
        StreamConfig { name: "", subjects: vec![], max_age: Duration::ZERO, replicas: 1 }
    }
}

#[derive(Debug, Deserialize)]
// lint: expect(unused_pub) api for other workspaces
pub struct DurableInfo {
    /// Not delivered yet.
    pub num_pending: u64,
    /// Delivered and not acked yet.
    pub num_ack_pending: u64,
}

#[derive(Serialize)]
struct CreateConsumerRequest<'a> {
    stream_name: &'a str,
    config: ConsumerConfig<'a>,
}

#[derive(Serialize)]
struct ConsumerConfig<'a> {
    durable_name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    filter_subject: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    filter_subjects: Option<&'a [&'a str]>,
    ack_policy: &'static str,
    #[serde(serialize_with = "nanos")]
    ack_wait: Duration,
    max_ack_pending: i64,
    #[serde(flatten)]
    start: StartPosition,
    replay_policy: &'static str,
}

#[derive(Serialize, Deserialize)]
struct StartPosition {
    deliver_policy: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    opt_start_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    opt_start_time: Option<String>,
}

#[derive(Deserialize)]
struct ExistingConsumer {
    config: StartPosition,
}

#[derive(Deserialize)]
struct ErrorResponse {
    error: Option<ApiError>,
}

// of a publish, only a stream that stored the message has a sequence for it
#[derive(Deserialize)]
struct PublishAck {
    error: Option<ApiError>,
    seq: Option<u64>,
}

#[derive(Deserialize)]
struct ApiError {
    #[serde(default)]
    err_code: u32,
    #[serde(default)]
    description: String,
}

impl ApiError {
    fn into_exception(self, subject: &str) -> Exception {
        exception!(
            code = NATS_ERROR,
            "jetstream error, subject={subject}, code={}, description={}",
            self.err_code,
            self.description
        )
    }
}

impl Client {
    pub async fn create_or_update_stream(&self, config: &StreamConfig) -> Result<(), Exception> {
        let name = config.name;
        log!("create or update stream, name={name}");
        let payload = serde_json::to_vec(config)?;
        let update = format!("$JS.API.STREAM.UPDATE.{name}");
        let Err(error) = self.call_jetstream(&update, &payload).await? else { return Ok(()) };
        if error.err_code != STREAM_NOT_FOUND {
            return Err(error.into_exception(&update));
        }
        let create = format!("$JS.API.STREAM.CREATE.{name}");
        self.call_jetstream(&create, &payload).await?.map_err(|error| error.into_exception(&create))?;
        Ok(())
    }

    /// Creates a durable pull consumer that starts with the messages published after it is created. Without subjects it
    /// gets every message of the stream. Without ack a message is done once it is delivered, never redelivered.
    // lint: expect(unused_pub) api for other workspaces
    pub async fn create_or_update_consumer(
        &self,
        stream: &str,
        name: &str,
        subjects: &[&str],
        ack: bool,
    ) -> Result<(), Exception> {
        log!("create or update consumer, stream={stream}, name={name}, subjects={subjects:?}, ack={ack}");
        let request = CreateConsumerRequest {
            stream_name: stream,
            config: ConsumerConfig {
                durable_name: name,
                filter_subject: if let [subject] = subjects { Some(subject) } else { None },
                filter_subjects: (subjects.len() > 1).then_some(subjects),
                ack_policy: if ack { "explicit" } else { "none" },
                ack_wait: Duration::from_mins(30),
                // the framework bounds in-flight messages itself, the server must not throttle below that
                max_ack_pending: -1,
                start: self.start_position(stream, name).await?,
                replay_policy: "instant",
            },
        };
        let subject = format!("$JS.API.CONSUMER.CREATE.{stream}.{name}");
        self.call_jetstream(&subject, &serde_json::to_vec(&request)?)
            .await?
            .map_err(|error| error.into_exception(&subject))?;
        Ok(())
    }

    // the server rejects another one for an existing consumer, e.g. one recreated by hand to continue at a sequence
    async fn start_position(&self, stream: &str, name: &str) -> Result<StartPosition, Exception> {
        let subject = format!("$JS.API.CONSUMER.INFO.{stream}.{name}");
        match self.call_jetstream(&subject, b"").await? {
            Ok(payload) => Ok(parse::<ExistingConsumer>(&payload)?.config),
            Err(error) if error.err_code == CONSUMER_NOT_FOUND => {
                Ok(StartPosition { deliver_policy: "new".to_owned(), opt_start_seq: None, opt_start_time: None })
            }
            Err(error) => Err(error.into_exception(&subject)),
        }
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn consumer_info(&self, stream: &str, name: &str) -> Result<DurableInfo, Exception> {
        let subject = format!("$JS.API.CONSUMER.INFO.{stream}.{name}");
        let payload = self.call_jetstream(&subject, b"").await?.map_err(|error| error.into_exception(&subject))?;
        parse(&payload)
    }

    /// Returns false if there is no such consumer.
    pub async fn delete_consumer(&self, stream: &str, name: &str) -> Result<bool, Exception> {
        log!("delete consumer, stream={stream}, name={name}");
        let subject = format!("$JS.API.CONSUMER.DELETE.{stream}.{name}");
        match self.call_jetstream(&subject, b"").await? {
            Ok(_) => Ok(true),
            Err(error) if error.err_code == CONSUMER_NOT_FOUND => Ok(false),
            Err(error) => Err(error.into_exception(&subject)),
        }
    }

    async fn call_jetstream(&self, subject: &str, payload: &[u8]) -> Result<Result<Bytes, ApiError>, Exception> {
        let response = self.request(subject, payload).await?.payload;
        let error = parse::<ErrorResponse>(&response)?.error;
        Ok(error.map_or(Ok(response), Err))
    }
}

pub(crate) fn check_publish_ack(subject: &str, ack: &[u8]) -> Result<(), Exception> {
    match parse(ack)? {
        PublishAck { error: Some(error), .. } => Err(error.into_exception(subject)),
        PublishAck { seq: Some(_), .. } => Ok(()),
        PublishAck { .. } => {
            let ack = String::from_utf8_lossy(ack);
            Err(exception!(code = NATS_ERROR, "reply is not an ack of a stream, subject={subject}, reply={ack}"))
        }
    }
}

fn parse<T: DeserializeOwned>(response: &[u8]) -> Result<T, Exception> {
    serde_json::from_slice(response).map_err(|err| {
        let response = String::from_utf8_lossy(response);
        exception!(code = NATS_ERROR, source = err, "invalid jetstream response, response={response}")
    })
}

fn nanos<S: Serializer>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u128(duration.as_nanos())
}

#[cfg(test)]
mod tests {
    use super::check_publish_ack;

    #[test]
    fn publish_ack() {
        check_publish_ack("a", br#"{"stream":"s","seq":1}"#).unwrap();
        check_publish_ack("a", br#"{"stream":"s","seq":1,"duplicate":true}"#).unwrap();

        let error = br#"{"error":{"code":503,"err_code":10077,"description":"maximum messages exceeded"},"stream":"s","seq":0}"#;
        assert!(check_publish_ack("a", error).unwrap_err().message.contains("maximum messages exceeded"));
        // a subscriber of the subject replied, not the stream
        check_publish_ack("a", b"{}").unwrap_err();
    }
}
