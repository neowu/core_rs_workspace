use std::time::Duration;

use bytes::Bytes;
use framework::console;
use framework::exception;
use framework::exception::Exception;
use framework::http::APPLICATION_OCTET_STREAM;
use framework::http::HeaderName;
use framework::http::HeaderValue;
use framework::http::HttpClient;
use framework::http::HttpClientConfig;
use framework::http::HttpRequest;
use framework::http::Method;
use framework::http::StatusCode;
use framework::http::TEXT_PLAIN;
use framework::http::header;
use framework::log;
use framework::span;
use framework::stats;
use percent_encoding::NON_ALPHANUMERIC;
use percent_encoding::utf8_percent_encode;

use crate::error_code::CLICKHOUSE_ERROR;
use crate::row::RowWriter;
use crate::row::read_rows;
use crate::sql::build_sql;
use crate::sql::write_columns;

mod column;
mod row;
mod sql;
pub mod types;

pub use column::ArrayWriter;
pub use column::ColumnReader;
pub use column::ColumnWriter;
pub use column::MapWriter;
pub use column::ReadColumn;
pub use column::WriteColumn;
pub use row::FieldType;
pub use row::InsertRow;
pub use row::RowType;
pub use row::SelectRow;
pub use sql::QueryParam;

mod error_code {
    use framework::exception::ErrorCode;

    pub(super) const CLICKHOUSE_ERROR: ErrorCode = ErrorCode::new("CLICKHOUSE_ERROR");
}

const USER: HeaderName = HeaderName::from_static("x-clickhouse-user");
const KEY: HeaderName = HeaderName::from_static("x-clickhouse-key");
const EXCEPTION_CODE: HeaderName = HeaderName::from_static("x-clickhouse-exception-code");

pub struct ClickHouse {
    client: HttpClient,
    url: String,
    user: HeaderValue,
    password: HeaderValue,
}

impl ClickHouse {
    pub fn new(url: &str, user: &str, password: &str, database: Option<&str>) -> ClickHouse {
        console!("create clickhouse client, url={url}, user={user}, db={database:?}");
        // the server holds the response until the query completes, so an error always comes with its status
        // async_insert is on by default on the server, see spec/clickhouse.md
        let mut url = format!("{}/?wait_end_of_query=1&async_insert=0", url.trim_end_matches('/'));
        if let Some(database) = database {
            url.push_str("&database=");
            url.extend(utf8_percent_encode(database, NON_ALPHANUMERIC));
        }
        // a sensitive value is not logged with the headers
        let mut password = HeaderValue::from_str(password).expect("password must be a valid header value");
        password.set_sensitive(true);

        ClickHouse {
            client: HttpClient::new(HttpClientConfig {
                // a statement can be a long insert from select, e.g. a daily archive
                timeout: Duration::from_mins(10),
                // shorter than keep_alive_timeout of any server, it was 3s by default
                pool_idle_timeout: Duration::from_secs(2),
                enable_fallback_dns_cache: true,
                ..HttpClientConfig::default()
            }),
            url,
            user: HeaderValue::from_str(user).expect("user must be a valid header value"),
            password,
        }
    }

    // each `?` in sql is replaced client-side by the corresponding param, in order; use `??` for a literal `?`
    pub async fn execute(&self, sql: &str, params: &[&dyn QueryParam]) -> Result<(), Exception> {
        let _span = span!("clickhouse");
        log!("execute, sql={sql}, params={params:?}");
        self.query(sql, params, None).await?;
        Ok(())
    }

    // fails if there is more than one row, same as framework_postgres
    // lint: expect(unused_pub) api for other workspaces
    pub async fn select_one<T: SelectRow>(
        &self,
        sql: &str,
        params: &[&dyn QueryParam],
    ) -> Result<Option<T>, Exception> {
        let _span = span!("clickhouse");
        log!("select_one, sql={sql}, params={params:?}");
        let mut rows = self.select(sql, params, 2).await?;
        stats!(clickhouse_read_rows = rows.len());
        if rows.len() > 1 {
            return Err(exception!(code = CLICKHOUSE_ERROR, "failed to select one, error=MORE_THAN_ONE_ROW"));
        }
        Ok(rows.pop())
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn select_all<T: SelectRow>(&self, sql: &str, params: &[&dyn QueryParam]) -> Result<Vec<T>, Exception> {
        let _span = span!("clickhouse");
        log!("select_all, sql={sql}, params={params:?}");
        let rows = self.select(sql, params, usize::MAX).await?;
        stats!(clickhouse_read_rows = rows.len());
        Ok(rows)
    }

    // rows may own their data or borrow it, e.g. a row pointing into the message it is written for,
    // so a batch costs no copy of the data it already has
    pub async fn insert<T: InsertRow>(&self, rows: &[T]) -> Result<(), Exception> {
        let _span = span!("clickhouse");
        log!("insert, table={}, rows={}", T::TABLE, rows.len());
        if rows.is_empty() {
            return Ok(());
        }
        let bytes = self.insert_rows(rows).await?;
        stats!(clickhouse_write_rows = rows.len(), clickhouse_write_bytes = bytes);
        Ok(())
    }

    async fn select<T: SelectRow>(
        &self,
        sql: &str,
        params: &[&dyn QueryParam],
        limit: usize,
    ) -> Result<Vec<T>, Exception> {
        let data = self.query(sql, params, Some(T::TYPE)).await?;
        read_rows(&data, limit)
    }

    async fn query(
        &self,
        sql: &str,
        params: &[&dyn QueryParam],
        row_type: Option<RowType>,
    ) -> Result<Bytes, Exception> {
        let mut request = self.request("&default_format=RowBinaryWithNamesAndTypes")?;
        request.body(build_sql(sql, params, row_type)?, TEXT_PLAIN);
        self.send(request).await
    }

    async fn insert_rows<T: InsertRow>(&self, rows: &[T]) -> Result<usize, Exception> {
        let mut writer = RowWriter::new();
        for row in rows {
            writer.write(row)?;
        }
        let rows = writer.finish()?;

        let mut sql = format!("INSERT INTO {}(", T::TABLE);
        write_columns(&mut sql, T::COLUMNS.iter().copied());
        sql.push_str(") FORMAT RowBinary");

        let mut request = self.request(&format!("&query={}", utf8_percent_encode(&sql, NON_ALPHANUMERIC)))?;
        request.headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("lz4"));
        request.body(rows.lz4, APPLICATION_OCTET_STREAM);
        self.send(request).await?;
        Ok(rows.bytes)
    }

    fn request(&self, query: &str) -> Result<HttpRequest, Exception> {
        let mut request = HttpRequest::new(Method::POST, format!("{}{query}", self.url))?;
        request.headers.insert(USER, self.user.clone());
        request.headers.insert(KEY, self.password.clone());
        Ok(request)
    }

    // the message becomes the error response of an api and the server text can contain sql,
    // so it has only the exception name, the text is in the source
    async fn send(&self, request: HttpRequest) -> Result<Bytes, Exception> {
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|err| exception!(code = CLICKHOUSE_ERROR, source = err, "failed to call clickhouse"))?;
        if response.status != StatusCode::OK || response.headers.contains_key(EXCEPTION_CODE) {
            let body = String::from_utf8_lossy(&response.body);
            return Err(exception!(
                code = CLICKHOUSE_ERROR,
                source = exception!("status={}, body={}", response.status.as_str(), body.trim()),
                "failed to call clickhouse, error={}",
                exception_name(&body)
            ));
        }
        Ok(response.body)
    }
}

// e.g. "Code: 60. DB::Exception: ... (UNKNOWN_TABLE) (version 25.8.1.1 (official build))"
fn exception_name(body: &str) -> &str {
    body.rfind(" (version ")
        .and_then(|end| body[..end].strip_suffix(')')?.rsplit_once('('))
        .map(|(_, name)| name)
        .filter(|name| {
            !name.is_empty() && name.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        })
        .unwrap_or("BAD_RESPONSE")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn name_from_server_error() {
        let body = "Code: 60. DB::Exception: Unknown table expression identifier 'foo' in scope SELECT * FROM foo. (UNKNOWN_TABLE) (version 25.8.1.1 (official build))\n";
        assert_eq!(exception_name(body), "UNKNOWN_TABLE");
    }

    #[test]
    fn name_ignores_parens_in_message() {
        let body = "Code: 62. DB::Exception: Syntax error: failed at position 8 ('(') (line 1, col 8): (SELECT. (SYNTAX_ERROR) (version 25.8.1.1 (official build))";
        assert_eq!(exception_name(body), "SYNTAX_ERROR");
    }

    // e.g. from a load balancer
    #[test]
    fn name_of_other_response() {
        assert_eq!(exception_name(""), "BAD_RESPONSE");
        assert_eq!(exception_name("502 Bad Gateway"), "BAD_RESPONSE");
        assert_eq!(exception_name("upstream error (version 1.0)"), "BAD_RESPONSE");
        assert_eq!(exception_name("error () (version 1.0)"), "BAD_RESPONSE");
    }
}
