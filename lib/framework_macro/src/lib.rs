use syn::Error;

mod api;
mod api_type;
mod clickhouse;
mod e2e_test;
mod model;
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

/// Derives `framework_clickhouse::InsertRow` for a struct with `#[table]`, and `framework_clickhouse::SelectRow` for
/// one that owns its data; every field names its column with `#[column(name = "..")]`, see spec/clickhouse.md.
#[proc_macro_derive(Row, attributes(table, column))]
pub fn row(stream: proc_macro::TokenStream) -> proc_macro::TokenStream {
    clickhouse::row::build(stream.into()).unwrap_or_else(Error::into_compile_error).into()
}

/// Derives `framework_clickhouse::WriteColumn` / `ReadColumn` for a fieldless enum mapped to a clickhouse Enum8 column,
/// carried as the i8 discriminant, e.g. `Ok = 1` <-> `1`.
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

/// `#[e2e_test]` runs the test on the multi thread runtime within a log action named after the fn,
/// see spec/test/spec.md. Keep one per file: only the first of a test binary logs.
#[proc_macro_attribute]
pub fn e2e_test(_attr: proc_macro::TokenStream, item: proc_macro::TokenStream) -> proc_macro::TokenStream {
    e2e_test::build(item.into()).unwrap_or_else(Error::into_compile_error).into()
}
