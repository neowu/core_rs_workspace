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

/// Maps a struct to a postgres row: `framework_postgres::SelectRow` for a query result, with `#[table]` also insert,
/// update and delete, and a const per column to build conditions with. See spec/postgres.md.
#[proc_macro_derive(PostgresRow, attributes(table, column, primary_key))]
pub fn postgres_row(stream: proc_macro::TokenStream) -> proc_macro::TokenStream {
    postgres::row::build(stream.into()).unwrap_or_else(Error::into_compile_error).into()
}

/// Maps a struct to a clickhouse row: `framework_clickhouse::SelectRow` if it owns its data, with `#[table]` also
/// `framework_clickhouse::InsertRow`. See spec/clickhouse.md.
#[proc_macro_derive(ClickHouseRow, attributes(table, column))]
pub fn clickhouse_row(stream: proc_macro::TokenStream) -> proc_macro::TokenStream {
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
