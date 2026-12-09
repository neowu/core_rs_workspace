use crate::exception::Exception;

pub mod error_code {
    use crate::exception::ErrorCode;

    pub const VALIDATION_ERROR: ErrorCode = ErrorCode::new("VALIDATION_ERROR");
}

#[diagnostic::on_unimplemented(
    message = "`{Self}` does not implement `Validator`",
    note = "add `#[derive(Validate)]` to `{Self}`, it's required by `#[api]` / `#[nats_api]` request and `#[validate]` field"
)]
pub trait Validator {
    fn validate(&self) -> Result<(), Exception>;
}

impl<T: Validator> Validator for Option<T> {
    fn validate(&self) -> Result<(), Exception> {
        if let Some(value) = self {
            value.validate()?;
        }
        Ok(())
    }
}

impl<T: Validator> Validator for Vec<T> {
    fn validate(&self) -> Result<(), Exception> {
        for value in self {
            value.validate()?;
        }
        Ok(())
    }
}

#[macro_export]
macro_rules! validation_error {
    ($(severity = $severity:expr,)? $format:literal $($arg:tt)*) => {{
        #[allow(unused_mut)]
        let mut result = $crate::exception::Exception {
            severity: $crate::exception::Severity::Warn,
            code: ::core::option::Option::Some($crate::validate::error_code::VALIDATION_ERROR),
            message: ::std::format!($format $($arg)*),
            location: ::core::option::Option::Some(::core::panic::Location::caller()),
            source: ::core::option::Option::None,
        };
        $(
            result.severity = {
                // lets the call site write `severity = Error`
                #[allow(unused_imports, clippy::enum_glob_use)]
                use $crate::exception::Severity::*;
                $severity
            };
        )?
        result
    }};
}
