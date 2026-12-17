use crate::monitor::api::MessageApiDefinition;
use crate::monitor::api::type_validator::TypeValidator;
use crate::monitor::api::warnings::ApiWarnings;

// a publisher is identified by topic. Removing one is compatible: consumers just stop receiving
pub(crate) fn validate_message_api(previous: &MessageApiDefinition, current: &MessageApiDefinition) -> ApiWarnings {
    let mut types = TypeValidator::new(&previous.types, &current.types);
    for previous_topic in &previous.topics {
        let topic = &previous_topic.name;
        let previous_type = &previous_topic.message_type;
        if let Some(current_topic) = current.topics.iter().find(|current| current.name == *topic) {
            let current_type = &current_topic.message_type;
            if previous_type != current_type {
                types
                    .warnings
                    .warning(format!("renamed message type of {topic} from {previous_type} to {current_type}"));
            }
            // consumers read the message as they read a response
            types.validate_type(previous_type, current_type, false);
        } else {
            types.warnings.warning(format!("removed message publisher, topic={topic}"));
            types.remove_reference_type(previous_type, true);
        }
    }
    for current_topic in &current.topics {
        if previous.topics.iter().all(|previous| previous.name != current_topic.name) {
            types.warnings.warning(format!("added message publisher, topic={}", current_topic.name));
        }
    }
    types.validate_types();
    types.warnings
}

#[cfg(test)]
mod tests {
    use std::fs;

    use framework::json::from_json;

    use super::validate_message_api;
    use crate::monitor::api::MessageApiDefinition;
    use crate::monitor::api::warnings::ApiWarnings;

    fn definition(path: &str) -> MessageApiDefinition {
        let path = format!("{}/tests/assets/{path}", env!("CARGO_MANIFEST_DIR"));
        from_json(&fs::read_to_string(path).expect("asset must exist")).expect("asset must be a valid definition")
    }

    fn validate(current: &str) -> ApiWarnings {
        validate_message_api(
            &definition("message_api_validator/previous.json"),
            &definition(&format!("message_api_validator/{current}.json")),
        )
    }

    #[test]
    fn no_change() {
        let warnings = validate("previous");
        assert_eq!(warnings.result(), None);
    }

    #[test]
    fn rename_message_type() {
        let warnings = validate("rename_message_type");
        assert_eq!(warnings.result(), Some("WARN"));
        assert_eq!(
            warnings.warnings,
            ["renamed message type of customer-updated from CustomerUpdatedMessage to CustomerUpdatedMessageV2"]
        );
    }

    #[test]
    fn remove_not_null_field() {
        let warnings = validate("remove_not_null_field");
        assert_eq!(warnings.result(), Some("ERROR"));
        assert_eq!(
            warnings.errors,
            ["removed @NotNull from field CustomerUpdatedMessage.id", "removed field CustomerUpdatedMessage.name"]
        );
        assert!(warnings.warnings.is_empty());
    }

    #[test]
    fn add_not_null_field() {
        let warnings = validate("add_not_null_field");
        assert_eq!(warnings.result(), Some("WARN"));
        assert_eq!(
            warnings.warnings,
            ["added @NotNull to field CustomerUpdatedMessage.address", "added field CustomerUpdatedMessage.other"]
        );
    }

    #[test]
    fn rename_topic() {
        let warnings = validate("rename_topic");
        assert_eq!(warnings.result(), Some("WARN"));
        assert_eq!(
            warnings.warnings,
            ["removed message publisher, topic=customer-updated", "added message publisher, topic=customer-updated-v2",]
        );
    }

    #[test]
    fn remove_topic() {
        let warnings = validate("remove_topic");
        assert_eq!(warnings.result(), Some("WARN"));
        assert_eq!(
            warnings.warnings,
            [
                "removed message publisher, topic=customer-updated",
                "removed type CustomerUpdatedMessage",
                "removed type Address",
            ]
        );
    }
}
