use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

use framework::exception;
use framework::exception::Exception;
use framework::http::HttpClient;
use framework::http::HttpClientConfig;
use framework::http::HttpRequest;
use framework::http::Method;
use framework::http::StatusCode;
use framework::json;
use framework::schedule::JobContext;
use serde::Deserialize;
use serde::Deserializer;
use serde::de::DeserializeOwned;

use crate::AppState;
use crate::kafka::stat_handler::StatMessage;
use crate::monitor::Monitor;
use crate::monitor::api::api_validator::validate_api;
use crate::monitor::api::message_api_validator::validate_message_api;
use crate::monitor::api::warnings::ApiWarnings;
use crate::monitor::stat_message;

mod api_validator;
mod message_api_validator;
mod type_validator;
mod warnings;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ApiConfig {
    // base url of each java core-ng service, e.g. https://website
    services: Vec<String>,
}

pub(crate) struct ApiMonitor {
    services: Vec<String>,
    client: HttpClient,
    // key is the app the service reports as, a change is found against the definition of the previous run
    previous_apis: Mutex<HashMap<String, ApiDefinition>>,
    previous_message_apis: Mutex<HashMap<String, MessageApiDefinition>>,
}

impl ApiMonitor {
    pub(crate) fn new(config: ApiConfig) -> ApiMonitor {
        assert!(!config.services.is_empty(), "api services must not be empty");
        // services are called by internal address, with self signed certs
        let client = HttpClient::new(HttpClientConfig { accept_invalid_cert: true, ..HttpClientConfig::default() });
        ApiMonitor {
            services: config.services,
            client,
            previous_apis: Mutex::new(HashMap::new()),
            previous_message_apis: Mutex::new(HashMap::new()),
        }
    }

    async fn check(&self, monitor: &Monitor, service: &str) -> Result<(), Exception> {
        let current: ApiDefinition = self.get(format!("{service}/_sys/api")).await?;
        // the lock must not be held over the publish
        let message = check_api(&mut self.previous_apis.lock().unwrap(), current);
        if let Some(message) = message {
            monitor.publish(&message).await?;
        }

        let current: MessageApiDefinition = self.get(format!("{service}/_sys/api/message")).await?;
        let message = check_message_api(&mut self.previous_message_apis.lock().unwrap(), current);
        if let Some(message) = message {
            monitor.publish(&message).await?;
        }
        Ok(())
    }

    async fn get<T: DeserializeOwned>(&self, url: String) -> Result<T, Exception> {
        let response = self.client.execute(HttpRequest::new(Method::GET, url)?).await?;
        let body = response.text()?;
        if response.status != StatusCode::OK {
            return Err(exception!("failed to call sys api, status={}, response={body}", response.status.as_str()));
        }
        json::from_json(body)
    }
}

pub(crate) async fn api_monitor_job(state: Arc<AppState>, _context: JobContext) -> Result<(), Exception> {
    let monitor = &state.monitor;
    let api = monitor.api.as_ref().expect("job is only scheduled with api config");
    let mut result = Ok(());
    // one service failing must not stop the others from being checked
    for service in &api.services {
        if let Err(err) = api.check(monitor, service).await {
            monitor.publish_failure(env!("CARGO_PKG_NAME"), service, &err).await?;
            result = Err(err);
        }
    }
    result
}

fn check_api(previous: &mut HashMap<String, ApiDefinition>, current: ApiDefinition) -> Option<StatMessage> {
    // version is the hash of the definition, validate only if it changed
    let warnings = previous
        .get(&current.app)
        .filter(|previous| previous.version != current.version)
        .map(|previous| validate_api(previous, &current));
    let message = warnings.and_then(|warnings| changed_message(&current.app, "API_CHANGED", &warnings));
    previous.insert(current.app.clone(), current);
    message
}

fn check_message_api(
    previous: &mut HashMap<String, MessageApiDefinition>,
    current: MessageApiDefinition,
) -> Option<StatMessage> {
    let warnings = previous
        .get(&current.app)
        .filter(|previous| previous.version != current.version)
        .map(|previous| validate_message_api(previous, &current));
    let message = warnings.and_then(|warnings| changed_message(&current.app, "MESSAGE_API_CHANGED", &warnings));
    previous.insert(current.app.clone(), current);
    message
}

// published under the app whose api changed, so the alert is routed to its owner
fn changed_message(app: &str, error_code: &str, warnings: &ApiWarnings) -> Option<StatMessage> {
    let result = warnings.result()?;
    Some(stat_message(app, None, result, error_code, warnings.error_message()))
}

// GET /_sys/api of java core-ng, only the fields validated
#[derive(Debug, Deserialize)]
pub(crate) struct ApiDefinition {
    app: String,
    // hash of the definition
    version: String,
    services: Vec<Service>,
    types: Vec<TypeDefinition>,
}

#[derive(Debug, Deserialize)]
struct Service {
    name: String,
    operations: Vec<Operation>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Operation {
    name: String,
    method: String,
    path: String,
    #[serde(default, deserialize_with = "null_as_default")]
    path_params: Vec<PathParam>,
    request_type: Option<String>,
    // void if the method returns nothing
    response_type: String,
    #[serde(default, deserialize_with = "null_as_default")]
    optional: bool,
    #[serde(default, deserialize_with = "null_as_default")]
    deprecated: bool,
}

#[derive(Debug, Deserialize)]
struct PathParam {
    name: String,
    r#type: String,
}

// GET /_sys/api/message of java core-ng
#[derive(Debug, Deserialize)]
pub(crate) struct MessageApiDefinition {
    app: String,
    version: String,
    topics: Vec<MessageTopic>,
    types: Vec<TypeDefinition>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MessageTopic {
    name: String,
    message_type: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TypeDefinition {
    name: String,
    // bean or enum
    r#type: String,
    #[serde(default, deserialize_with = "null_as_default")]
    fields: Vec<Field>,
    #[serde(default, deserialize_with = "null_as_default")]
    enum_constants: Vec<EnumConstant>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Field {
    name: String,
    r#type: String,
    // List has the item type, Map the key and value types, flattened if the value is a List
    #[serde(default, deserialize_with = "null_as_default")]
    type_params: Vec<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    constraints: Constraints,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Constraints {
    #[serde(default, deserialize_with = "null_as_default")]
    not_null: bool,
}

#[derive(Debug, Deserialize)]
struct EnumConstant {
    name: String,
    value: String,
}

// java core-ng writes an unset field as null
fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use framework::json::from_json;

    use super::ApiDefinition;
    use super::MessageApiDefinition;
    use super::check_api;
    use super::check_message_api;

    fn api(version: &str, fields: &str) -> ApiDefinition {
        let json = format!(
            r#"{{"app": "website", "version": "{version}", "services": [], "types": [
                {{"name": "Customer", "type": "bean", "fields": [{fields}]}}
            ]}}"#
        );
        from_json(&json).unwrap()
    }

    fn message_api(version: &str, topic: &str) -> MessageApiDefinition {
        let json = format!(
            r#"{{"app": "website", "version": "{version}", "topics": [
                {{"name": "{topic}", "messageType": "Customer"}}
            ], "types": [{{"name": "Customer", "type": "bean", "fields": []}}]}}"#
        );
        from_json(&json).unwrap()
    }

    const ID: &str = r#"{"name": "id", "type": "String", "constraints": {"notNull": true}}"#;

    #[test]
    fn api_changed() {
        let mut previous = HashMap::new();
        // nothing to compare with on the first run
        assert!(check_api(&mut previous, api("1", ID)).is_none());
        // same version is not validated
        assert!(check_api(&mut previous, api("1", "")).is_none());
        assert!(check_api(&mut previous, api("1", ID)).is_none());

        let message = check_api(&mut previous, api("2", "")).unwrap();
        assert_eq!(message.app, "website");
        assert_eq!(message.host, None);
        assert_eq!(message.result, "ERROR");
        assert_eq!(message.error_code.as_deref(), Some("API_CHANGED"));
        assert_eq!(message.error_message.as_deref(), Some("*incompatible changes*\n* removed field Customer.id\n"));

        // the current definition replaced the previous one
        assert!(check_api(&mut previous, api("2", "")).is_none());
    }

    #[test]
    fn api_changed_without_difference() {
        let mut previous = HashMap::new();
        assert!(check_api(&mut previous, api("1", ID)).is_none());
        assert!(check_api(&mut previous, api("2", ID)).is_none());
    }

    #[test]
    fn message_api_changed() {
        let mut previous = HashMap::new();
        assert!(check_message_api(&mut previous, message_api("1", "customer-updated")).is_none());

        let message = check_message_api(&mut previous, message_api("2", "customer-updated-v2")).unwrap();
        assert_eq!(message.app, "website");
        assert_eq!(message.result, "WARN");
        assert_eq!(message.error_code.as_deref(), Some("MESSAGE_API_CHANGED"));
    }
}
