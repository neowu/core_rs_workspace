use std::collections::HashMap;

use framework::time::DateTime;
use framework_kafka::Topic;
use framework_macro::ApiType;
use framework_macro::Validate;
use serde::Deserialize;
use serde::Serialize;

pub(crate) const STAT_TOPIC: Topic<StatMessage> = Topic::new("stat");

// stat message schema from java core-ng framework, monitors publish it as well
#[derive(Debug, Serialize, Deserialize, ApiType, Validate)]
pub(crate) struct StatMessage {
    pub(crate) id: String,
    pub(crate) date: DateTime,
    pub(crate) app: String,
    pub(crate) host: Option<String>,
    pub(crate) result: String,
    pub(crate) error_code: Option<String>,
    pub(crate) error_message: Option<String>,
    pub(crate) stats: Option<HashMap<String, f64>>,
    pub(crate) info: Option<HashMap<String, String>>,
}
