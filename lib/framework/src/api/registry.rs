use std::collections::BTreeMap;

use serde::Serialize;
use serde::Serializer;

use crate::api::definition::TypeDefinition;

/// Collects named type definitions while walking api types.
#[derive(Debug, Default)]
pub struct TypeRegistry {
    // value is (full rust type name, definition), definition is None while the type is being defined (recursive type)
    types: BTreeMap<&'static str, (&'static str, Option<TypeDefinition>)>,
}

impl TypeRegistry {
    /// Returns true if the type is new and must be defined by `define`.
    /// Panics if another rust type has the same simple name, names must be unique within the app.
    pub fn reserve(&mut self, name: &'static str, rust_type: &'static str) -> bool {
        if let Some((existing, _)) = self.types.get(name) {
            assert!(*existing == rust_type, "duplicate api type name, name={name}, types=[{existing}, {rust_type}]");
            return false;
        }
        self.types.insert(name, (rust_type, None));
        true
    }

    pub fn define(&mut self, definition: TypeDefinition) {
        let name = definition.name();
        let entry =
            self.types.get_mut(name).unwrap_or_else(|| panic!("type must be reserved before define, name={name}"));
        entry.1 = Some(definition);
    }
}

// the type definitions sorted by name, a type is only left undefined while it is being walked
impl Serialize for TypeRegistry {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.types.values().filter_map(|(_, definition)| definition.as_ref()))
    }
}

#[cfg(test)]
mod tests {
    use std::any::type_name;

    use super::*;
    use crate::api::ApiType;
    use crate::api::definition::Constraints;
    use crate::api::definition::FieldDefinition;
    use crate::api::definition::TypeRef;

    struct Child;

    impl ApiType for Child {
        fn type_ref(registry: &mut TypeRegistry) -> TypeRef {
            if registry.reserve("Child", type_name::<Self>()) {
                let fields = vec![FieldDefinition {
                    name: "value",
                    r#type: <i32 as ApiType>::type_ref(registry),
                    constraints: Constraints { min: Some(1), ..Constraints::default() },
                }];
                registry.define(TypeDefinition::Struct { name: "Child", fields });
            }
            TypeRef::Ref { name: "Child" }
        }
    }

    // recursive type, children: Vec<Node>, child: Option<Child>
    struct Node;

    impl ApiType for Node {
        fn type_ref(registry: &mut TypeRegistry) -> TypeRef {
            if registry.reserve("Node", type_name::<Self>()) {
                let fields = vec![
                    FieldDefinition {
                        name: "children",
                        r#type: <Vec<Node> as ApiType>::type_ref(registry),
                        constraints: Constraints::default(),
                    },
                    FieldDefinition {
                        name: "child",
                        r#type: <Option<Child> as ApiType>::type_ref(registry),
                        constraints: Constraints::default(),
                    },
                ];
                registry.define(TypeDefinition::Struct { name: "Node", fields });
            }
            TypeRef::Ref { name: "Node" }
        }
    }

    #[test]
    fn recursive_type() {
        let mut registry = TypeRegistry::default();
        assert_eq!(<Node as ApiType>::type_ref(&mut registry), TypeRef::Ref { name: "Node" });

        assert_eq!(registry.types.len(), 2);
        let Some((_, Some(TypeDefinition::Struct { fields, .. }))) = registry.types.get("Node") else {
            panic!("must be struct")
        };
        assert_eq!(fields[0].r#type, TypeRef::List { item: Box::new(TypeRef::Ref { name: "Node" }) });
        assert_eq!(fields[1].r#type, TypeRef::Option { item: Box::new(TypeRef::Ref { name: "Child" }) });
    }

    #[test]
    #[should_panic(expected = "duplicate api type name")]
    fn duplicate_type_name() {
        let mut registry = TypeRegistry::default();
        registry.reserve("Child", "a::Child");
        registry.reserve("Child", "b::Child");
    }
}
