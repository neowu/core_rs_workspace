use std::borrow::Cow;
use std::error::Error;
use std::fmt;
use std::fmt::Debug;
use std::fmt::Display;
use std::fmt::Formatter;
use std::panic::Location;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

use crate::string::intern;
use crate::write_str;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Severity {
    #[serde(rename = "INFO")]
    Info = 1,
    #[serde(rename = "WARN")]
    Warn = 2,
    #[serde(rename = "ERROR")]
    Error = 3,
}

impl Severity {
    // lint: expect(unused_pub) api for other workspaces
    pub const fn as_str(self) -> &'static str {
        match self {
            Severity::Info => "INFO",
            Severity::Warn => "WARN",
            Severity::Error => "ERROR",
        }
    }
}

impl Display for Severity {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Declare each code once as a `const`, in the `error_code` module of its crate or subsystem.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorCode(&'static str);

impl ErrorCode {
    pub const fn new(code: &'static str) -> ErrorCode {
        ErrorCode(code)
    }

    pub(crate) const fn as_str(self) -> &'static str {
        self.0
    }
}

impl Serialize for ErrorCode {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.0)
    }
}

// a received code is interned, the set of codes across services is small and fixed
impl<'de> Deserialize<'de> for ErrorCode {
    fn deserialize<D>(deserializer: D) -> Result<ErrorCode, D::Error>
    where
        D: Deserializer<'de>,
    {
        let code = Cow::<str>::deserialize(deserializer)?;
        Ok(ErrorCode(intern(&code)))
    }
}

impl Display for ErrorCode {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

pub struct Exception {
    pub severity: Severity,
    pub code: Option<ErrorCode>,
    pub message: String,
    pub location: Option<&'static Location<'static>>,
    pub source: Option<Box<Exception>>,
}

impl Exception {
    // used to convert Box<dyn Error>
    // lint: expect(unused_pub) api for other workspaces
    #[inline]
    #[track_caller]
    pub fn from_dyn(error: &dyn Error) -> Exception {
        Exception {
            severity: Severity::Error,
            code: None,
            message: error.to_string(),
            location: Some(Location::caller()),
            source: source(error.source()),
        }
    }

    #[inline]
    pub(crate) fn backtrace(&self) -> String {
        let mut trace = String::with_capacity(256);
        let mut index = 0;
        let mut current_source = Some(self);
        while let Some(source) = current_source {
            if index > 0 {
                trace.push('\n');
            }
            write_str!(trace, "{index}: {} ", source.severity);
            if let Some(code) = source.code {
                write_str!(trace, "[{code}] ");
            }
            write_str!(trace, "{}", source.message);
            if let Some(location) = source.location {
                write_str!(trace, " at {location}");
            }
            index += 1;
            current_source = source.source.as_ref().map(Box::as_ref);
        }
        trace
    }
}

impl Debug for Exception {
    #[inline]
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, f)
    }
}

impl Display for Exception {
    #[inline]
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}\n{}", self.message, self.backtrace())
    }
}

#[macro_export]
macro_rules! exception {
    ($(severity = $severity:expr,)? $(code = $code:expr,)? $(source = $source:expr,)? $format:literal $($arg:tt)*) => {{
        #[allow(unused_mut)]
        let mut result = $crate::exception::Exception {
            severity: $crate::exception::Severity::Error,
            code: ::core::option::Option::None,
            message: ::std::format!($format $($arg)*),
            location: ::core::option::Option::Some(::core::panic::Location::caller()),
            source: ::core::option::Option::None,
        };
        $(
            result.severity = {
                // lets the call site write `severity = Warn`
                #[allow(unused_imports, clippy::enum_glob_use)]
                use $crate::exception::Severity::*;
                $severity
            };
        )?
        $( result.code = ::core::option::Option::Some($code); )?
        $( result.source = ::core::option::Option::Some(::std::boxed::Box::new($crate::exception::Exception::from($source))); )?
        result
    }};
}

fn source(error: Option<&(dyn Error + 'static)>) -> Option<Box<Exception>> {
    error.map(|e| {
        Box::new(Exception {
            severity: Severity::Error,
            code: None,
            message: e.to_string(),
            location: None,
            source: source(e.source()),
        })
    })
}

impl<T> From<T> for Exception
where
    T: Error + 'static,
{
    /// The location is where `?` converted the error.
    #[inline]
    #[track_caller]
    fn from(error: T) -> Exception {
        Exception {
            severity: Severity::Error,
            code: None,
            message: error.to_string(),
            location: Some(Location::caller()),
            source: source(error.source()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backtrace_with_single() {
        let location = Location::caller();
        let exception = Exception {
            severity: Severity::Error,
            code: Some(ErrorCode::new("E001")),
            message: "bad input".to_owned(),
            location: Some(location),
            source: None,
        };
        assert_eq!(exception.backtrace(), format!("0: ERROR [E001] bad input at {location}"));
    }

    #[test]
    fn backtrace_with_nested_error() {
        let root_location = Location::caller();
        let top_location = Location::caller();
        let root = Exception {
            severity: Severity::Error,
            code: None,
            message: "root cause".to_owned(),
            location: Some(root_location),
            source: None,
        };
        let middle = Exception {
            severity: Severity::Error,
            code: Some(ErrorCode::new("MID")),
            message: "middle".to_owned(),
            location: None,
            source: Some(Box::new(root)),
        };
        let top = Exception {
            severity: Severity::Warn,
            code: Some(ErrorCode::new("TOP")),
            message: "top".to_owned(),
            location: Some(top_location),
            source: Some(Box::new(middle)),
        };
        assert_eq!(
            top.backtrace(),
            format!(
                "0: WARN [TOP] top at {top_location}\n1: ERROR [MID] middle\n2: ERROR root cause at {root_location}"
            )
        );
    }

    #[test]
    fn question_mark_records_where_it_converted() {
        let line = line!() + 1;
        let result: Result<i32, Exception> = (|| Ok("x".parse::<i32>()?))();
        let location = result.unwrap_err().location.expect("location must be set");
        assert_eq!((location.file(), location.line()), (file!(), line));
    }

    #[test]
    fn macro_records_call_site() {
        let source = "x".parse::<i32>().unwrap_err();
        let line = line!() + 1;
        let exception = crate::exception!(source = source, "bad input");
        let location = exception.location.expect("location must be set");
        assert_eq!((location.file(), location.line()), (file!(), line));
        let source_location = exception.source.expect("source must be set").location.expect("location must be set");
        assert_eq!((source_location.file(), source_location.line()), (file!(), line));
    }

    #[test]
    fn compare_severity() {
        assert_eq!(Severity::Info, Severity::Info);
        assert!(Severity::Info < Severity::Warn);
        assert!(Severity::Warn < Severity::Error);
    }
}
