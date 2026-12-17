use std::collections::HashMap;
use std::collections::HashSet;

use crate::monitor::api::Field;
use crate::monitor::api::TypeDefinition;
use crate::monitor::api::warnings::ApiWarnings;

const SIMPLE_TYPES: [&str; 10] = [
    "String",
    "Boolean",
    "Integer",
    "Long",
    "Double",
    "BigDecimal",
    "LocalDate",
    "LocalDateTime",
    "ZonedDateTime",
    "LocalTime",
];
const COLLECTION_TYPES: [&str; 2] = ["Map", "List"];

enum CompareTypeResult {
    // simple types and match
    Match,
    // one is simple, or one is bean and another is enum, stop comparing
    NotMatch,
    // both are bean or enum, require further compare
    FurtherCompare,
}

/// Compares the types two definitions refer to. Types are validated from where they are used first,
/// as request or response decides what is compatible, then `validate_types` covers the rest.
pub(super) struct TypeValidator<'a> {
    previous_types: &'a [TypeDefinition],
    current_types: &'a [TypeDefinition],
    visited_previous_types: HashSet<&'a str>,
    visited_current_types: HashSet<&'a str>,
    // previous type, current type, is request
    validated_types: HashSet<(&'a str, &'a str, bool)>,
    // types referred by removed methods and fields, value is whether the removal is compatible
    removed_reference_types: HashMap<&'a str, bool>,
    pub(super) warnings: ApiWarnings,
}

impl<'a> TypeValidator<'a> {
    pub(super) fn new(previous_types: &'a [TypeDefinition], current_types: &'a [TypeDefinition]) -> TypeValidator<'a> {
        TypeValidator {
            previous_types,
            current_types,
            visited_previous_types: HashSet::new(),
            visited_current_types: HashSet::new(),
            validated_types: HashSet::new(),
            removed_reference_types: HashMap::new(),
            warnings: ApiWarnings::default(),
        }
    }

    // types not reached from any method or topic
    pub(super) fn validate_types(&mut self) {
        let left_previous_types: Vec<&'a TypeDefinition> = self
            .previous_types
            .iter()
            .filter(|r#type| !self.visited_previous_types.contains(r#type.name.as_str()))
            .collect();
        let mut left_current_types: Vec<&'a TypeDefinition> = self
            .current_types
            .iter()
            .filter(|r#type| !self.visited_current_types.contains(r#type.name.as_str()))
            .collect();

        for previous in left_previous_types {
            let Some(index) = left_current_types.iter().position(|current| current.name == previous.name) else {
                let warning = self.removed_reference_types.get(previous.name.as_str()) == Some(&true);
                self.warnings.add(warning, format!("removed type {}", previous.name));
                continue;
            };
            let current = left_current_types.remove(index);
            if previous.r#type == current.r#type {
                self.validate_type(&previous.name, &current.name, false);
            } else {
                // changed bean to enum or vice versa
                self.warnings
                    .error(format!("changed type {} from {} to {}", previous.name, previous.r#type, current.r#type));
            }
        }
        for current in left_current_types {
            self.warnings.warning(format!("added type {}", current.name));
        }
    }

    pub(super) fn validate_type(&mut self, previous_type: &'a str, current_type: &'a str, is_request: bool) {
        self.visited_previous_types.insert(previous_type);
        self.visited_current_types.insert(current_type);
        // a type is referred many times, and may refer to itself
        if !self.validated_types.insert((previous_type, current_type, is_request)) {
            return;
        }

        // not found if it is not a bean or enum, e.g. a simple type
        let (Some(previous), Some(current)) = (self.previous_type(previous_type), self.current_type(current_type))
        else {
            return;
        };
        if previous.r#type == "enum" {
            self.validate_enum_type(previous, current, is_request);
        } else {
            self.validate_bean_type(previous, current, is_request);
        }
    }

    fn validate_enum_type(&mut self, previous: &TypeDefinition, current: &TypeDefinition, is_request: bool) {
        let name = &previous.name;
        for previous_constant in &previous.enum_constants {
            let constant = &previous_constant.name;
            match current.enum_constants.iter().find(|current| current.name == *constant) {
                None => self.warnings.error(format!("removed enum value {name}.{constant}")),
                Some(current_constant) if current_constant.value != previous_constant.value => {
                    self.warnings.error(format!(
                        "changed enum value of {name}.{constant} from {} to {}",
                        previous_constant.value, current_constant.value
                    ));
                }
                Some(_) => {}
            }
        }
        for current_constant in &current.enum_constants {
            if previous.enum_constants.iter().all(|previous| previous.name != current_constant.name) {
                // the consumers of a response do not know the new value
                self.warnings.add(is_request, format!("added enum value {name}.{}", current_constant.name));
            }
        }
    }

    fn validate_bean_type(&mut self, previous: &'a TypeDefinition, current: &'a TypeDefinition, is_request: bool) {
        let name = &previous.name;
        for previous_field in &previous.fields {
            let field = &previous_field.name;
            let Some(current_field) = current.fields.iter().find(|current| current.name == *field) else {
                // the consumers of a response expect a not null field
                let warning = is_request || !previous_field.constraints.not_null;
                self.warnings.add(warning, format!("removed field {name}.{field}"));
                for previous_type in candidate_types(previous_field) {
                    self.remove_reference_type(previous_type, warning);
                }
                continue;
            };

            self.validate_field_type(name, previous_field, current_field, is_request);

            match (previous_field.constraints.not_null, current_field.constraints.not_null) {
                (false, true) => self.warnings.add(!is_request, format!("added @NotNull to field {name}.{field}")),
                (true, false) => self.warnings.add(is_request, format!("removed @NotNull from field {name}.{field}")),
                _ => {}
            }
        }
        for current_field in &current.fields {
            if previous.fields.iter().any(|previous| previous.name == current_field.name) {
                continue;
            }
            if is_request && current_field.constraints.not_null {
                self.warnings.error(format!("added field @NotNull {}.{}", current.name, current_field.name));
            } else {
                self.warnings.warning(format!("added field {}.{}", current.name, current_field.name));
            }
        }
    }

    fn validate_field_type(&mut self, name: &str, previous: &'a Field, current: &'a Field, is_request: bool) {
        let previous_types = candidate_types(previous);
        let current_types = candidate_types(current);
        let mut changed = previous_types.len() != current_types.len();
        for (previous_type, current_type) in previous_types.into_iter().zip(current_types) {
            match self.compare_type(previous_type, current_type) {
                CompareTypeResult::Match => {}
                CompareTypeResult::NotMatch => changed = true,
                CompareTypeResult::FurtherCompare => self.validate_type(previous_type, current_type, is_request),
            }
        }
        if changed {
            self.warnings.error(format!(
                "changed field type of {name}.{} from {} to {}",
                previous.name,
                field_type(previous),
                field_type(current)
            ));
        }
    }

    fn compare_type(&self, previous_type: &str, current_type: &str) -> CompareTypeResult {
        let builtin = |r#type: &str| SIMPLE_TYPES.contains(&r#type) || COLLECTION_TYPES.contains(&r#type);
        if builtin(previous_type) || builtin(current_type) {
            return if previous_type == current_type { CompareTypeResult::Match } else { CompareTypeResult::NotMatch };
        }
        match (self.previous_type(previous_type), self.current_type(current_type)) {
            (Some(previous), Some(current)) if previous.r#type == current.r#type => CompareTypeResult::FurtherCompare,
            _ => CompareTypeResult::NotMatch,
        }
    }

    /// Marks the type, and the types it refers to, as removed with the method or field referring to it.
    pub(super) fn remove_reference_type(&mut self, type_name: &'a str, warning: bool) {
        // not found if it is not a bean or enum, e.g. simple type, collection type, void
        let Some(r#type) = self.previous_type(type_name) else { return };
        // an incompatible removal overrides a compatible one, the same or less is already applied to its fields
        match self.removed_reference_types.get(type_name) {
            Some(&removed) if removed == warning || !removed => return,
            _ => self.removed_reference_types.insert(type_name, warning),
        };

        if r#type.r#type == "bean" {
            for field in &r#type.fields {
                for candidate_type in candidate_types(field) {
                    self.remove_reference_type(candidate_type, warning);
                }
            }
        }
    }

    fn previous_type(&self, name: &str) -> Option<&'a TypeDefinition> {
        self.previous_types.iter().find(|r#type| r#type.name == name)
    }

    fn current_type(&self, name: &str) -> Option<&'a TypeDefinition> {
        self.current_types.iter().find(|r#type| r#type.name == name)
    }
}

fn candidate_types(field: &Field) -> Vec<&str> {
    let mut types = vec![field.r#type.as_str()];
    types.extend(field.type_params.iter().map(String::as_str));
    types
}

fn field_type(field: &Field) -> String {
    match (field.r#type.as_str(), field.type_params.as_slice()) {
        ("List", [item]) => format!("List<{item}>"),
        ("Map", [key, list, item]) if list == "List" => format!("Map<{key}, List<{item}>>"),
        ("Map", [key, value]) => format!("Map<{key}, {value}>"),
        _ => field.r#type.clone(),
    }
}

#[cfg(test)]
mod tests {
    use framework::json::from_json;

    use super::TypeValidator;
    use super::field_type;
    use crate::monitor::api::Field;
    use crate::monitor::api::TypeDefinition;

    #[test]
    fn field_type_with_type_params() {
        let field = |json: &str| from_json::<Field>(json).unwrap();
        assert_eq!(field_type(&field(r#"{"name": "f", "type": "String", "typeParams": null}"#)), "String");
        assert_eq!(field_type(&field(r#"{"name": "f", "type": "List", "typeParams": ["String"]}"#)), "List<String>");
        assert_eq!(
            field_type(&field(r#"{"name": "f", "type": "Map", "typeParams": ["String", "Long"]}"#)),
            "Map<String, Long>"
        );
        assert_eq!(
            field_type(&field(r#"{"name": "f", "type": "Map", "typeParams": ["String", "List", "Long"]}"#)),
            "Map<String, List<Long>>"
        );
    }

    #[test]
    fn type_refers_to_itself() {
        let types = |json: &str| from_json::<Vec<TypeDefinition>>(json).unwrap();
        let previous = types(
            r#"[{"name": "Node", "type": "bean", "fields": [
                {"name": "children", "type": "List", "typeParams": ["Node"], "constraints": {"notNull": true}},
                {"name": "name", "type": "String", "constraints": {"notNull": true}}
            ]}]"#,
        );
        let current = types(
            r#"[{"name": "Node", "type": "bean", "fields": [
                {"name": "children", "type": "List", "typeParams": ["Node"], "constraints": {"notNull": true}}
            ]}]"#,
        );

        let mut validator = TypeValidator::new(&previous, &current);
        validator.validate_types();
        assert_eq!(validator.warnings.errors, ["removed field Node.name"]);

        let mut validator = TypeValidator::new(&previous, &[]);
        validator.remove_reference_type("Node", true);
        validator.validate_types();
        assert_eq!(validator.warnings.warnings, ["removed type Node"]);
    }
}
