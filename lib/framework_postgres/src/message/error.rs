use framework::exception;
use framework::exception::Exception;
use framework::write_str;

use super::reader::Body;

pub(crate) struct ServerError {
    severity: String,
    sqlstate: String,
    message: String,
    detail: String,
    hint: String,
}

impl ServerError {
    pub(crate) fn read(mut body: Body<'_>) -> Result<ServerError, Exception> {
        let mut error = ServerError {
            severity: String::new(),
            sqlstate: String::new(),
            message: String::new(),
            detail: String::new(),
            hint: String::new(),
        };
        loop {
            let [field] = body.array()?;
            if field == 0 {
                return Ok(error);
            }
            let value = body.string()?;
            match field {
                b'S' => error.severity = value,
                b'C' => error.sqlstate = value,
                b'M' => error.message = value,
                b'D' => error.detail = value,
                b'H' => error.hint = value,
                _ => {}
            }
        }
    }

    // class 23, e.g. unique violation: the data is refused, the connection and its statements are fine
    pub(crate) fn is_constraint_violation(&self) -> bool {
        self.sqlstate.starts_with("23")
    }

    pub(crate) fn into_exception(self) -> Exception {
        let mut message = format!("{}: {}, sqlstate={}", self.severity, self.message, self.sqlstate);
        if !self.detail.is_empty() {
            write_str!(message, ", detail={}", self.detail);
        }
        if !self.hint.is_empty() {
            write_str!(message, ", hint={}", self.hint);
        }
        exception!("{message}")
    }
}

#[cfg(test)]
mod tests {
    use super::Body;
    use super::ServerError;

    #[test]
    fn read() {
        let data = b"SERROR\0VERROR\0C23505\0Mduplicate key\0DKey (id)=(1) already exists.\0Hhint\0Fnbtinsert.c\0\0";
        let error = ServerError::read(Body { data }).unwrap();
        assert!(error.is_constraint_violation());
        assert_eq!(
            error.into_exception().message,
            "ERROR: duplicate key, sqlstate=23505, detail=Key (id)=(1) already exists., hint=hint"
        );

        let error = ServerError::read(Body { data: b"SERROR\0C42P01\0Mno table\0\0" }).unwrap();
        assert!(!error.is_constraint_violation());
        assert_eq!(error.into_exception().message, "ERROR: no table, sqlstate=42P01");
    }
}
