use std::ops::Not;

use serde::Serialize;

use crate::time::Time;

#[derive(Debug, Serialize)]
pub struct ServiceDefinition {
    pub name: &'static str,
    pub operations: Vec<OperationDefinition>,
}

#[derive(Debug, Serialize)]
pub struct OperationDefinition {
    pub name: &'static str,
    #[serde(flatten)]
    pub endpoint: Endpoint,
    /// None for an operation without request param.
    pub request: Option<TypeRef>,
    /// None for `Result<(), Exception>`.
    pub response: Option<TypeRef>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(tag = "protocol", rename_all = "snake_case")]
pub enum Endpoint {
    Http { method: &'static str, path: &'static str },
    Nats { subject: &'static str },
}

/// A topic the app consumes (a nats subject is one), with the message type.
#[derive(Debug, Serialize)]
pub(super) struct MessageDefinition {
    pub(super) topic: &'static str,
    pub(super) r#type: TypeRef,
}

/// A job of the scheduler, `PUT /_sys/job/trigger` runs it by name.
#[derive(Debug, Serialize)]
pub(crate) struct JobDefinition {
    pub(crate) name: &'static str,
    #[serde(flatten)]
    pub(crate) trigger: JobTrigger,
}

#[derive(Debug, Serialize)]
#[serde(tag = "trigger", rename_all = "snake_case")]
pub(crate) enum JobTrigger {
    FixedRate {
        interval_secs: i64,
    },
    /// Time of day in `timezone`, the offset of the scheduler.
    Daily {
        time: Time,
        timezone: String,
    },
}

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TypeDefinition {
    Struct { name: &'static str, fields: Vec<FieldDefinition> },
    Enum { name: &'static str, values: Vec<&'static str> },
}

impl TypeDefinition {
    pub(super) const fn name(&self) -> &'static str {
        match self {
            TypeDefinition::Struct { name, .. } | TypeDefinition::Enum { name, .. } => name,
        }
    }
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct FieldDefinition {
    /// Name on the wire, the `#[serde(rename)]` value if there is one.
    pub name: &'static str,
    pub r#type: TypeRef,
    #[serde(skip_serializing_if = "Constraints::is_empty")]
    pub constraints: Constraints,
}

/// Validation rules declared by `#[derive(Validate)]` attributes.
#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub struct Constraints {
    #[serde(skip_serializing_if = "Not::not")]
    pub not_blank: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_length: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_length: Option<i64>,
}

impl Constraints {
    fn is_empty(&self) -> bool {
        *self == Constraints::default()
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TypeRef {
    /// Rust type name as is, e.g. `i32`, `String`, `Uuid`, `DateTime`.
    Primitive {
        name: &'static str,
    },
    Option {
        item: Box<TypeRef>,
    },
    List {
        item: Box<TypeRef>,
    },
    /// Json array of fixed length, one type per position.
    Tuple {
        items: Vec<TypeRef>,
    },
    /// Json object with string keys.
    Map {
        value: Box<TypeRef>,
    },
    /// Reference to a named type in `ApiDefinition::types`.
    Ref {
        name: &'static str,
    },
}
