use std::collections::HashSet;

use crate::monitor::api::ApiDefinition;
use crate::monitor::api::Operation;
use crate::monitor::api::type_validator::TypeValidator;
use crate::monitor::api::warnings::ApiWarnings;

struct ServiceOperation<'a> {
    service: &'a str,
    operation: &'a Operation,
}

impl ServiceOperation<'_> {
    fn signature(&self) -> String {
        let operation = self.operation;
        let deprecated = if operation.deprecated { "@Deprecated " } else { "" };
        format!("{deprecated}@{} @Path(\"{}\") {}.{}", operation.method, operation.path, self.service, operation.name)
    }

    fn method(&self) -> String {
        format!("{}.{}", self.service, self.operation.name)
    }

    fn response_type(&self) -> String {
        let response_type = &self.operation.response_type;
        if self.operation.optional { format!("Optional<{response_type}>") } else { response_type.clone() }
    }
}

pub(crate) fn validate_api(previous: &ApiDefinition, current: &ApiDefinition) -> ApiWarnings {
    let mut types = TypeValidator::new(&previous.types, &current.types);
    validate_operations(&mut types, &operations(previous), &operations(current));
    types.validate_types();
    types.warnings.remove_duplicate_warnings();
    types.warnings
}

fn operations(definition: &ApiDefinition) -> Vec<ServiceOperation<'_>> {
    let mut operations = Vec::new();
    for service in &definition.services {
        for operation in &service.operations {
            operations.push(ServiceOperation { service: &service.name, operation });
        }
    }
    operations
}

// a method is identified by http method and path, service and method name can be renamed
fn validate_operations<'a>(
    types: &mut TypeValidator<'a>,
    previous_operations: &[ServiceOperation<'a>],
    current_operations: &[ServiceOperation<'a>],
) {
    let mut matched = HashSet::new();
    for previous in previous_operations {
        let key = (previous.operation.method.as_str(), previous.operation.path.as_str());
        let current = current_operations
            .iter()
            .find(|current| (current.operation.method.as_str(), current.operation.path.as_str()) == key);
        if let Some(current) = current {
            matched.insert(key);
            validate_operation(types, previous, current);
        } else {
            // a deprecated method is expected to be removed
            let deprecated = previous.operation.deprecated;
            types.warnings.add(deprecated, format!("removed method {}", previous.signature()));
            if let Some(request_type) = &previous.operation.request_type {
                types.remove_reference_type(request_type, deprecated);
            }
            types.remove_reference_type(&previous.operation.response_type, deprecated);
        }
    }
    for current in current_operations {
        if !matched.contains(&(current.operation.method.as_str(), current.operation.path.as_str())) {
            types.warnings.warning(format!("added method {}", current.signature()));
        }
    }
}

fn validate_operation<'a>(
    types: &mut TypeValidator<'a>,
    previous: &ServiceOperation<'a>,
    current: &ServiceOperation<'a>,
) {
    let previous_method = previous.method();
    let current_method = current.method();
    if previous_method != current_method {
        types.warnings.warning(format!("renamed method {previous_method} to {current_method}"));
    }

    // both have the same path params, as the path is the same
    for (previous_param, current_param) in previous.operation.path_params.iter().zip(&current.operation.path_params) {
        if previous_param.r#type != current_param.r#type {
            types.warnings.error(format!(
                "changed pathParam {} of {previous_method} from {} to {}",
                previous_param.name, previous_param.r#type, current_param.r#type
            ));
        }
    }

    match (&previous.operation.request_type, &current.operation.request_type) {
        (Some(previous_type), Some(current_type)) => {
            if previous_type != current_type {
                types.warnings.warning(format!(
                    "renamed request type of {previous_method} from {previous_type} to {current_type}"
                ));
            }
            types.validate_type(previous_type, current_type, true);
        }
        (None, None) => {}
        (previous_type, current_type) => {
            types.warnings.error(format!(
                "changed request type of {previous_method} from {} to {}",
                previous_type.as_deref().unwrap_or("null"),
                current_type.as_deref().unwrap_or("null")
            ));
        }
    }

    let previous_type = &previous.operation.response_type;
    let current_type = &current.operation.response_type;
    let void = previous_type == "void" || current_type == "void";
    if previous.operation.optional != current.operation.optional || (void && previous_type != current_type) {
        types.warnings.error(format!(
            "changed response type of {previous_method} from {} to {}",
            previous.response_type(),
            current.response_type()
        ));
    } else if !void {
        types.validate_type(previous_type, current_type, false);
    }

    match (previous.operation.deprecated, current.operation.deprecated) {
        (true, false) => types.warnings.warning(format!("removed @Deprecated from method {previous_method}")),
        (false, true) => types.warnings.warning(format!("added @Deprecated to method {previous_method}")),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use framework::json::from_json;

    use super::validate_api;
    use crate::monitor::api::ApiDefinition;
    use crate::monitor::api::warnings::ApiWarnings;

    fn definition(path: &str) -> ApiDefinition {
        let path = format!("{}/tests/assets/{path}", env!("CARGO_MANIFEST_DIR"));
        from_json(&fs::read_to_string(path).expect("asset must exist")).expect("asset must be a valid definition")
    }

    fn validate(previous: &str, current: &str) -> ApiWarnings {
        validate_api(
            &definition(&format!("api_validator/{previous}.json")),
            &definition(&format!("api_validator/{current}.json")),
        )
    }

    #[test]
    fn no_change() {
        let warnings = validate("previous", "previous");
        assert_eq!(warnings.result(), None);
    }

    #[test]
    fn rename() {
        let warnings = validate("previous", "rename");
        assert_eq!(warnings.result(), Some("WARN"));
        assert_eq!(
            warnings.warnings,
            [
                "renamed method CustomerAJAXService.get to NewCustomerAJAXService.newGet",
                "renamed method CustomerAJAXService.create to NewCustomerAJAXService.create",
                "renamed request type of CustomerAJAXService.create from RegisterAJAXRequest to NewRegisterAJAXRequest",
            ]
        );
    }

    #[test]
    fn add_not_null_field() {
        let warnings = validate("previous", "add_not_null_field");
        assert_eq!(warnings.result(), Some("ERROR"));
        assert_eq!(warnings.warnings, ["added field GetCustomerAJAXResponse.group"]);
        assert_eq!(warnings.errors, ["added field @NotNull RegisterAJAXRequest.group"]);
    }

    #[test]
    fn change_field_type() {
        let warnings = validate("previous", "change_field_type");
        assert_eq!(warnings.result(), Some("ERROR"));
        assert!(warnings.warnings.is_empty());
        assert_eq!(
            warnings.errors,
            [
                "changed field type of GetCustomerAJAXResponse.name from String to List<String>",
                "changed field type of RegisterAJAXRequest.email from String to Map<String, GetCustomerAJAXResponse>",
            ]
        );
    }

    #[test]
    fn change_response_type() {
        let warnings = validate("previous", "change_response_type");
        assert_eq!(warnings.result(), Some("ERROR"));
        assert!(warnings.warnings.is_empty());
        assert_eq!(
            warnings.errors,
            [
                "changed response type of CustomerAJAXService.get from GetCustomerAJAXResponse to Optional<GetCustomerAJAXResponse>",
                "changed response type of CustomerAJAXService.create from void to GetCustomerAJAXResponse",
            ]
        );
    }

    #[test]
    fn deprecate_method() {
        let warnings = validate("previous", "deprecate_method");
        assert_eq!(warnings.result(), Some("WARN"));
        assert_eq!(
            warnings.warnings,
            [
                "added @Deprecated to method CustomerAJAXService.get",
                r#"added method @GET @Path("/ajax/customer/:id/v2") CustomerAJAXService.getV2"#,
                "added type GetCustomerAJAXResponseV2",
            ]
        );
    }

    #[test]
    fn remove_deprecated_method() {
        let warnings = validate("deprecate_method", "remove_deprecated_method");
        assert_eq!(warnings.result(), Some("WARN"));
        assert_eq!(
            warnings.warnings,
            [
                r#"removed method @Deprecated @GET @Path("/ajax/customer/:id") CustomerAJAXService.get"#,
                "removed type GetCustomerAJAXResponse",
            ]
        );
    }

    #[test]
    fn remove_method() {
        let warnings = validate("previous", "remove_method");
        assert_eq!(warnings.result(), Some("ERROR"));
        assert!(warnings.warnings.is_empty());
        assert_eq!(
            warnings.errors,
            [
                r#"removed method @GET @Path("/ajax/customer/:id") CustomerAJAXService.get"#,
                "removed type GetCustomerAJAXResponse",
                "removed type Address",
                "removed type ErrorCode",
            ]
        );
    }

    #[test]
    fn change_enum_value() {
        let warnings = validate("previous", "change_enum_values");
        assert_eq!(warnings.result(), Some("ERROR"));
        assert_eq!(
            warnings.errors,
            [
                "changed enum value of ErrorCode.ERROR_1 from ERROR_1 to ERROR_1_CHANGED",
                "removed enum value ErrorCode.ERROR_2",
                "added enum value ErrorCode.ERROR_3",
            ]
        );
    }

    #[test]
    fn remove_field() {
        let warnings = validate("previous", "remove_field");
        assert_eq!(warnings.result(), Some("WARN"));
        assert_eq!(
            warnings.warnings,
            [
                "removed field GetCustomerAJAXResponse.address",
                "removed field RegisterAJAXRequest.password",
                "removed type Address",
            ]
        );
    }
}
