use std::fmt;
use std::fmt::Debug;
use std::fmt::Display;
use std::fmt::Formatter;
use std::ops::Deref;
use std::str;

use bytes::Bytes;
use framework::exception;
use framework::exception::Exception;

use crate::error_code::VALKEY_ERROR;

// a string of a reply, used as `&str`; it is a slice of the buffer the reply was read into, not a copy, and keeps that
// buffer alive, so convert it to `String` to hold a small value for long
#[derive(PartialEq, Eq)]
pub struct ValkeyString(Bytes);

impl ValkeyString {
    pub(crate) fn new(bytes: Bytes) -> Result<ValkeyString, Exception> {
        str::from_utf8(&bytes)
            .map_err(|err| exception!(code = VALKEY_ERROR, source = err, "invalid reply, string is not utf-8"))?;
        Ok(ValkeyString(bytes))
    }
}

impl Deref for ValkeyString {
    type Target = str;

    fn deref(&self) -> &str {
        // validated by new, and Bytes is immutable
        unsafe { str::from_utf8_unchecked(&self.0) }
    }
}

impl Display for ValkeyString {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(&**self, f)
    }
}

impl Debug for ValkeyString {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Debug::fmt(&**self, f)
    }
}
