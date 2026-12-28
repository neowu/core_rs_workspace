use std::ops::DerefMut;

use framework::exception;
use framework::exception::Exception;
use framework::log;
use framework::pool::ResourceGuard;
use framework::span;
use framework::warn;

use crate::connection::Connection;
use crate::connection::ConnectionManager;
use crate::error_code::DB_ERROR;
use crate::executor::Executor;

// rollback if dropped without commit/rollback, e.g. returned early by `?`
pub struct Transaction<'a> {
    conn: ResourceGuard<'a, ConnectionManager>,
    completed: bool,
}

impl<'a> Transaction<'a> {
    pub(crate) async fn begin(mut conn: ResourceGuard<'a, ConnectionManager>) -> Result<Transaction<'a>, Exception> {
        let _span = span!("db");
        log!("begin transaction");
        conn.command("BEGIN").await?;
        Ok(Transaction { conn, completed: false })
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn commit(mut self) -> Result<(), Exception> {
        let _span = span!("db");
        log!("commit transaction");
        self.check_failed()?;
        self.conn.command("COMMIT").await?;
        self.completed = true;
        Ok(())
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn rollback(mut self) -> Result<(), Exception> {
        let _span = span!("db");
        log!("rollback transaction");
        if self.conn.is_broken() {
            // broken connection is discarded at release, server rolls back on disconnect
            self.completed = true;
            return Ok(());
        }
        self.conn.command("ROLLBACK").await?;
        self.completed = true;
        Ok(())
    }

    fn check_failed(&self) -> Result<(), Exception> {
        if self.conn.is_broken() || self.conn.is_transaction_failed() {
            return Err(exception!(code = DB_ERROR, "transaction is aborted by a failed statement"));
        }
        Ok(())
    }
}

impl Executor for &mut Transaction<'_> {
    async fn __conn(self) -> Result<impl DerefMut<Target = Connection> + Send, Exception> {
        self.check_failed()?;
        Ok(&mut *self.conn)
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.completed {
            // the pool discards a connection in transaction, there is no way to send ROLLBACK here
            warn!(error_code = DB_ERROR, "transaction dropped without commit or rollback, discard connection");
        }
    }
}
