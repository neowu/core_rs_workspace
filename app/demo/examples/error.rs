#![allow(unused_crate_dependencies)]
use framework::console;
use framework::exception::Exception;
use framework::exception::Severity;
use framework::validation_error;

pub fn main() {
    let error = abc().expect_err("test");
    console!("{error}");
    let error1 = test2().expect_err("test");
    console!("{error1}");
}

fn abc() -> Result<(), Exception> {
    Err(validation_error!("some field is wrong"))
}

fn test2() -> Result<(), Exception> {
    Err(validation_error!("some field is wrong", severity = Severity::Error))
}
