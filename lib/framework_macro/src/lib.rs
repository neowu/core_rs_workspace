use syn::Error;

mod api;
mod api_type;
mod clickhouse;
mod integration_test;
mod model;
mod nats_api;
mod postgres;
mod validate;

/// `#[derive(Validate)]` with field attributes `#[range]`, `#[length]`, `#[validate]` and `#[not_blank]`,
/// see spec/validate.md.
#[proc_macro_derive(Validate, attributes(range, length, validate, not_blank))]
pub fn validate(stream: proc_macro::TokenStream) -> proc_macro::TokenStream {
    validate::build(stream.into()).unwrap_or_else(Error::into_compile_error).into()
}

/// Derives `framework_postgres::Entity` for a struct, plus a `FIELD_<NAME>` const per column, from `#[table]`,
/// `#[primary_key]` and `#[column]`, see spec/postgres.md.
#[proc_macro_derive(Entity, attributes(table, column, primary_key))]
pub fn entity(stream: proc_macro::TokenStream) -> proc_macro::TokenStream {
    postgres::entity::build(stream.into()).unwrap_or_else(Error::into_compile_error).into()
}

/// Derives `framework_postgres::FromRow` for a raw sql row type (a view of a query result); every field names
/// its column with `#[column(name = "..")]`, see spec/postgres.md.
#[proc_macro_derive(FromRow, attributes(column))]
pub fn from_row(stream: proc_macro::TokenStream) -> proc_macro::TokenStream {
    postgres::from_row::build(stream.into()).unwrap_or_else(Error::into_compile_error).into()
}

/// Derive serde `Serialize`/`Deserialize` for a fieldless enum mapped to a clickhouse Enum8 column;
/// serialized as the i8 discriminant, e.g. `Ok = 1` <-> `1`.
#[proc_macro_derive(Enum8)]
pub fn enum8(stream: proc_macro::TokenStream) -> proc_macro::TokenStream {
    clickhouse::enum8::build(stream.into()).unwrap_or_else(Error::into_compile_error).into()
}

/// `#[derive(ApiType)]` describes a request/response struct or unit enum for the api definition,
/// constraints come from the `#[derive(Validate)]` attributes, see spec/api_definition.md.
#[proc_macro_derive(ApiType)]
pub fn api_type(stream: proc_macro::TokenStream) -> proc_macro::TokenStream {
    api_type::build(stream.into()).unwrap_or_else(Error::into_compile_error).into()
}

/// `#[api]` derives a `framework::web` router builder and an HTTP client from a trait,
/// see spec/http_server_api.md.
#[proc_macro_attribute]
pub fn api(_attr: proc_macro::TokenStream, item: proc_macro::TokenStream) -> proc_macro::TokenStream {
    api::build(item.into()).unwrap_or_else(Error::into_compile_error).into()
}

/// `#[nats_api]` derives a NATS request/reply service builder and client from a trait, see spec/nats_api.md.
#[proc_macro_attribute]
pub fn nats_api(_attr: proc_macro::TokenStream, item: proc_macro::TokenStream) -> proc_macro::TokenStream {
    nats_api::build(item.into()).unwrap_or_else(Error::into_compile_error).into()
}

/// `#[integration_test]` runs an e2e test on the multi thread runtime within a log action named after the fn,
/// see spec/test/spec.md. Keep one per file: only the first of a test binary logs.
#[proc_macro_attribute]
pub fn integration_test(_attr: proc_macro::TokenStream, item: proc_macro::TokenStream) -> proc_macro::TokenStream {
    integration_test::build(item.into()).unwrap_or_else(Error::into_compile_error).into()
}
