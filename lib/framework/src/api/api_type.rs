use std::any::type_name;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;

use smallvec::Array;
use smallvec::SmallVec;
use uuid::Uuid;

use crate::api::definition::TypeDefinition;
use crate::api::definition::TypeRef;
use crate::api::registry::TypeRegistry;
use crate::exception::Severity;
use crate::time::Date;
use crate::time::DateTime;
use crate::time::Time;

/// A type used in api request/response, implemented by `#[derive(ApiType)]` for structs and enums,
/// and by framework for primitives and containers.
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not implement `ApiType`",
    note = "add `#[derive(ApiType)]` to `{Self}`, it's required by `#[api]` / `#[nats_api]` request, response and their fields"
)]
pub trait ApiType {
    fn type_ref(registry: &mut TypeRegistry) -> TypeRef;
}

/// Return type of an api method, `Result<T, Exception>`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can not be described as api response",
    note = "api method must return `Result<T, Exception>`, where `T` is `()` or has `#[derive(ApiType)]`"
)]
pub trait ApiResponse {
    fn type_ref(registry: &mut TypeRegistry) -> Option<TypeRef>;
}

impl<T: ApiType, E> ApiResponse for Result<T, E> {
    fn type_ref(registry: &mut TypeRegistry) -> Option<TypeRef> {
        Some(T::type_ref(registry))
    }
}

impl<E> ApiResponse for Result<(), E> {
    fn type_ref(_registry: &mut TypeRegistry) -> Option<TypeRef> {
        None
    }
}

macro_rules! primitive_api_type {
    ($($rust_type:ty),+ $(,)?) => {
        $(
            impl ApiType for $rust_type {
                fn type_ref(_registry: &mut TypeRegistry) -> TypeRef {
                    TypeRef::Primitive { name: stringify!($rust_type) }
                }
            }
        )+
    };
}

primitive_api_type! {
    String, bool,
    i8, i16, i32, i64, isize,
    u8, u16, u32, u64, usize,
    f32, f64,
    Uuid, Date, Time, DateTime,
}

// not derived in `exception`, which `api` already uses, the two modules would use each other in a circle
impl ApiType for Severity {
    fn type_ref(registry: &mut TypeRegistry) -> TypeRef {
        if registry.reserve("Severity", type_name::<Self>()) {
            let values = [Severity::Info, Severity::Warn, Severity::Error].map(Severity::as_str).to_vec();
            registry.define(TypeDefinition::Enum { name: "Severity", values });
        }
        TypeRef::Ref { name: "Severity" }
    }
}

impl<T: ApiType> ApiType for Option<T> {
    fn type_ref(registry: &mut TypeRegistry) -> TypeRef {
        TypeRef::Option { item: Box::new(T::type_ref(registry)) }
    }
}

impl<T: ApiType> ApiType for Vec<T> {
    fn type_ref(registry: &mut TypeRegistry) -> TypeRef {
        TypeRef::List { item: Box::new(T::type_ref(registry)) }
    }
}

impl<A: Array<Item: ApiType>> ApiType for SmallVec<A> {
    fn type_ref(registry: &mut TypeRegistry) -> TypeRef {
        TypeRef::List { item: Box::new(A::Item::type_ref(registry)) }
    }
}

impl<A: ApiType, B: ApiType> ApiType for (A, B) {
    fn type_ref(registry: &mut TypeRegistry) -> TypeRef {
        TypeRef::Tuple { items: vec![A::type_ref(registry), B::type_ref(registry)] }
    }
}

impl ApiType for Cow<'_, str> {
    fn type_ref(_registry: &mut TypeRegistry) -> TypeRef {
        TypeRef::Primitive { name: "String" }
    }
}

impl<T: ApiType> ApiType for Box<T> {
    fn type_ref(registry: &mut TypeRegistry) -> TypeRef {
        T::type_ref(registry)
    }
}

impl<V: ApiType, S> ApiType for HashMap<String, V, S> {
    fn type_ref(registry: &mut TypeRegistry) -> TypeRef {
        TypeRef::Map { value: Box::new(V::type_ref(registry)) }
    }
}

impl<V: ApiType> ApiType for BTreeMap<String, V> {
    fn type_ref(registry: &mut TypeRegistry) -> TypeRef {
        TypeRef::Map { value: Box::new(V::type_ref(registry)) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn map_type() {
        let mut registry = TypeRegistry::default();
        assert_eq!(
            <HashMap<String, Vec<Uuid>> as ApiType>::type_ref(&mut registry),
            TypeRef::Map { value: Box::new(TypeRef::List { item: Box::new(TypeRef::Primitive { name: "Uuid" }) }) }
        );
    }
}
