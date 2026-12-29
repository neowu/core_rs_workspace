use std::collections::HashMap;
use std::io::ErrorKind;
use std::time::Duration;

use framework::exception;
use framework::exception::Exception;
use framework::log;
use framework::pool::ResourceManager;
use framework::tcp;
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::column::QueryParam;
use crate::error_code::DB_ERROR;
use crate::message::Body;
use crate::message::MessageReader;
use crate::message::MessageWriter;
use crate::message::ServerError;
use crate::row::Column;
use crate::row::Discard;
use crate::row::RowHandler;
use crate::row::RowReader;
use crate::row::SelectRow;
use crate::row::read_columns;

mod scram;
mod startup;

pub(crate) use startup::Login;

const CANCEL_REQUEST: i32 = 80_877_102;
const TERMINATE: &[u8] = b"X\0\0\0\x04";

// sent by the server at the end of every round trip
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransactionStatus {
    Idle,
    Active,
    // the server refuses all statements until rollback, and commit is a rollback without an error
    Failed,
}

impl TransactionStatus {
    fn read(mut body: Body<'_>) -> Result<Self, Exception> {
        let [status] = body.array()?;
        match status {
            b'I' => Ok(Self::Idle),
            b'T' => Ok(Self::Active),
            b'E' => Ok(Self::Failed),
            _ => Err(exception!("unknown transaction status, status={}", char::from(status))),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Prepare {
    // kept for the life of the connection, only for sql of a bounded set
    Cached,
    Once,
}

struct Statement {
    name: String,
    params: Vec<u32>,
    columns: Vec<Column>,
}

#[doc(hidden)] // only reachable via Executor, used by framework
pub struct Connection {
    stream: TcpStream,
    reader: MessageReader,
    writer: MessageWriter,
    statements: HashMap<String, Statement>,
    // set until the reply is fully read, the connection is discarded at release instead of returned to the pool
    broken: bool,
    transaction_status: TransactionStatus,
    cancel_key: [u8; 8],
    query_timeout: Duration,
    url: &'static str,
}

impl Connection {
    pub(crate) async fn execute(
        &mut self,
        sql: &str,
        params: &[&dyn QueryParam],
        prepare: Prepare,
    ) -> Result<u64, Exception> {
        self.run(sql, params, prepare, &mut Discard).await
    }

    // reads up to limit rows, the rest is skipped
    pub(crate) async fn select<T: SelectRow + Send>(
        &mut self,
        sql: &str,
        params: &[&dyn QueryParam],
        prepare: Prepare,
        limit: usize,
    ) -> Result<Vec<T>, Exception> {
        let mut reader = RowReader::new(limit);
        self.run(sql, params, prepare, &mut reader).await?;
        reader.into_rows().map_err(|err| exception!(code = DB_ERROR, source = err, "failed to map row"))
    }

    // sql without params and result, by the simple query protocol
    pub(crate) async fn command(&mut self, sql: &str) -> Result<(), Exception> {
        self.writer.clear();
        self.writer.query(sql)?;
        self.call(None, &mut Discard).await?;
        Ok(())
    }

    pub(crate) const fn is_broken(&self) -> bool {
        self.broken
    }

    pub(crate) const fn is_transaction_failed(&self) -> bool {
        matches!(self.transaction_status, TransactionStatus::Failed)
    }

    // everything is sent in one round trip, also for a statement that is not prepared yet
    async fn run(
        &mut self,
        sql: &str,
        params: &[&dyn QueryParam],
        prepare: Prepare,
        handler: &mut dyn RowHandler,
    ) -> Result<u64, Exception> {
        let statement = self
            .write_statement(sql, params, prepare, handler)
            .map_err(|err| exception!(code = DB_ERROR, source = err, "failed to write statement"))?;
        self.call(statement.map(|statement| (sql, statement)), handler).await
    }

    // returns the statement to cache once the server described it
    fn write_statement(
        &mut self,
        sql: &str,
        params: &[&dyn QueryParam],
        prepare: Prepare,
        handler: &mut dyn RowHandler,
    ) -> Result<Option<Statement>, Exception> {
        self.writer.clear();
        let types = params.iter().map(|param| param.oid());
        let cached = if prepare == Prepare::Cached { self.statements.get(sql) } else { None };
        let mut new_statement = None;
        if let Some(statement) = cached
            && types.clone().eq(statement.params.iter().copied())
        {
            handler.columns(&statement.columns);
            self.writer.bind(&statement.name, params)?;
        } else {
            // same sql with params of other types runs unnamed, replacing the cached one would leak it on the server
            if prepare == Prepare::Cached && cached.is_none() {
                let name = format!("s{}", self.statements.len());
                new_statement = Some(Statement { name, params: types.collect(), columns: vec![] });
            }
            let name = new_statement.as_ref().map_or("", |statement| statement.name.as_str());
            self.writer.parse(name, sql, params)?;
            self.writer.describe(name)?;
            self.writer.bind(name, params)?;
        }
        self.writer.execute()?;
        self.writer.sync()?;
        Ok(new_statement)
    }

    async fn call(
        &mut self,
        statement: Option<(&str, Statement)>,
        handler: &mut dyn RowHandler,
    ) -> Result<u64, Exception> {
        // stays broken on io error, timeout, or when this future is dropped by caller (e.g. outer timeout or
        // select!), the query still runs on the connection and may abort the transaction
        self.broken = true;
        match timeout(self.query_timeout, self.round_trip(statement, handler)).await {
            Ok(result) => {
                result.map_err(|err| exception!(code = DB_ERROR, source = err, "failed to call db, url={}", self.url))
            }
            Err(_elapsed) => {
                log!("cancel query");
                match self.cancel().await {
                    Ok(()) => Err(exception!(code = DB_ERROR, "query timed out, url={}", self.url)),
                    Err(err) => Err(exception!(
                        code = DB_ERROR,
                        source = err,
                        "query timed out, failed to cancel, url={}",
                        self.url
                    )),
                }
            }
        }
    }

    async fn round_trip(
        &mut self,
        mut statement: Option<(&str, Statement)>,
        handler: &mut dyn RowHandler,
    ) -> Result<u64, Exception> {
        self.writer.send(&mut self.stream).await?;

        let mut rows = 0;
        let mut error = None;
        loop {
            let (kind, body) = match self.reader.next(&mut self.stream).await {
                Ok(message) => message,
                // the server closes the connection after a fatal error
                Err(err) => return Err(error.map_or(err, ServerError::into_exception)),
            };
            match kind {
                // parse complete, bind complete, param description, empty query
                b'1' | b'2' | b't' | b'I' => {}
                // row description or no data
                b'T' | b'n' => {
                    let columns = if kind == b'T' { read_columns(body)? } else { vec![] };
                    handler.columns(&columns);
                    if let Some((sql, statement)) = statement.take() {
                        self.statements.insert(sql.to_owned(), Statement { columns, ..statement });
                    }
                }
                b'D' => handler.row(body),
                b'C' => rows = affected_rows(body)?,
                b'E' => error = Some(ServerError::read(body)?),
                b'Z' => {
                    self.transaction_status = TransactionStatus::read(body)?;
                    break;
                }
                // e.g. COPY
                _ => return Err(exception!("unsupported message, kind={}", char::from(kind))),
            }
        }
        self.reader.shrink();

        // other errors can come from the state of the connection, e.g. a cached statement after its table is altered
        self.broken = error.as_ref().is_some_and(|error| !error.is_constraint_violation());
        error.map_or(Ok(rows), |error| Err(error.into_exception()))
    }

    // best effort, the query may complete before the server gets it
    async fn cancel(&self) -> Result<(), Exception> {
        let mut request = [0; 16];
        request[..4].copy_from_slice(&16_i32.to_be_bytes());
        request[4..8].copy_from_slice(&CANCEL_REQUEST.to_be_bytes());
        request[8..].copy_from_slice(&self.cancel_key);

        timeout(Duration::from_secs(5), async {
            let mut stream = TcpStream::connect(self.stream.peer_addr()?).await?;
            stream.write_all(&request).await?;
            stream.shutdown().await?;
            Ok(())
        })
        .await?
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // best effort, the server counts a session closed without it as abandoned
        if !self.broken {
            let _result = self.stream.try_write(TERMINATE);
        }
    }
}

// e.g. "INSERT 0 1", "UPDATE 1", "CREATE TABLE"
fn affected_rows(mut body: Body<'_>) -> Result<u64, Exception> {
    let tag = body.string()?;
    Ok(tag.rsplit(' ').next().and_then(|rows| rows.parse().ok()).unwrap_or(0))
}

pub(crate) struct ConnectionManager {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) login: Login,
    pub(crate) query_timeout: Duration,
    pub(crate) url: &'static str,
}

impl ResourceManager for ConnectionManager {
    type Target = Connection;

    async fn create(&self) -> Result<Connection, Exception> {
        // the url is added by Database::checkout, create only runs within it
        let mut stream = tcp::connect(&self.host, self.port)
            .await
            .map_err(|err| exception!(code = DB_ERROR, source = err, "failed to connect to db"))?;
        let mut reader = MessageReader::new();
        let mut writer = MessageWriter::new();
        let cancel_key = startup::login(&mut stream, &mut reader, &mut writer, &self.login)
            .await
            .map_err(|err| exception!(code = DB_ERROR, source = err, "failed to login to db"))?;

        Ok(Connection {
            stream,
            reader,
            writer,
            statements: HashMap::new(),
            broken: false,
            transaction_status: TransactionStatus::Idle,
            cancel_key,
            query_timeout: self.query_timeout,
            url: self.url,
        })
    }

    fn is_closed(item: &Connection) -> bool {
        // tokio tracks readiness, an open idle socket costs no syscall here; anything but "no data" is a
        // closed socket or an error sent before the server closes it. A connection in a transaction is not reused
        let mut buf = [0; 1];
        item.broken
            || item.transaction_status != TransactionStatus::Idle
            || !matches!(item.stream.try_read(&mut buf), Err(err) if err.kind() == ErrorKind::WouldBlock)
    }
}

#[cfg(test)]
mod tests {
    use super::Body;
    use super::TransactionStatus;
    use super::affected_rows;

    #[test]
    fn rows_of_command() {
        let rows = |data| affected_rows(Body { data }).unwrap();
        assert_eq!(rows(b"INSERT 0 2\0"), 2);
        assert_eq!(rows(b"UPDATE 13\0"), 13);
        assert_eq!(rows(b"CREATE TABLE\0"), 0);
    }

    #[test]
    fn transaction_status() {
        let status = |data| TransactionStatus::read(Body { data });
        assert_eq!(status(b"I").unwrap(), TransactionStatus::Idle);
        assert_eq!(status(b"T").unwrap(), TransactionStatus::Active);
        assert_eq!(status(b"E").unwrap(), TransactionStatus::Failed);
        assert_eq!(status(b"X").unwrap_err().message, "unknown transaction status, status=X");
    }
}
