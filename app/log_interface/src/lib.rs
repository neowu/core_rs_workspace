use std::collections::HashMap;

use framework::time::DateTime;
use framework_kafka::Topic;
use framework_macro::ApiType;
use framework_macro::Validate;
use serde::Deserialize;
use serde::Serialize;

pub const EVENT_TOPIC: Topic<EventMessage> = Topic::new("event-v2");

// event message schema from java core-ng framework
#[derive(Debug, Serialize, Deserialize, ApiType, Validate)]
pub struct EventMessage {
    pub id: String,
    pub timestamp: DateTime, // server received_time
    pub app: String,
    pub client_timestamp: DateTime,
    pub result: String,
    pub action: String,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub elapsed: i64,
    pub context: HashMap<String, String>,
    pub stats: Option<HashMap<String, f64>>,
    pub info: Option<HashMap<String, String>>,
}
