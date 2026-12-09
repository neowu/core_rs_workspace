#![allow(unused_crate_dependencies)]
use std::fmt::Debug;
use std::fs;

use framework::console;
use framework::exception;
use framework::exception::ErrorCode;
use framework::exception::Exception;
use framework::validation_error;

const CONFIG_ERROR: ErrorCode = ErrorCode::new("CONFIG_ERROR");

// each case prints the exception, the `at file:line:column` of every backtrace line is the point of the example
pub fn main() {
    print("`?` on a foreign error, the location is the `?`", question_mark());
    print("`?` on an Exception passes it through, the location stays where it was converted", pass_through());
    print("exception! with a source, both carry the call site", with_source());
    print("validation_error!", validation());
    print(".into() keeps the caller as well", into());
    print("caller lost: conversion passed as a function value", function_value());
}

fn print<T: Debug>(case: &str, result: Result<T, Exception>) {
    let exception = result.expect_err("every case fails");
    console!("{case}\n{exception}\n");
}

fn question_mark() -> Result<i32, Exception> {
    let port = "80a".parse::<i32>()?;
    Ok(port)
}

fn pass_through() -> Result<i32, Exception> {
    let port = question_mark()?;
    Ok(port)
}

fn with_source() -> Result<String, Exception> {
    let path = "/not/exist/app.conf";
    fs::read_to_string(path)
        .map_err(|err| exception!(code = CONFIG_ERROR, source = err, "failed to read config, path={path}"))
}

fn validation() -> Result<i32, Exception> {
    let port = 70000;
    if port > 9999 {
        return Err(validation_error!(severity = Error, "port must not be greater than 9999, value={port}"));
    }
    Ok(port)
}

fn into() -> Result<i32, Exception> {
    match "80a".parse::<i32>() {
        Ok(port) => Ok(port),
        Err(err) => Err(err.into()),
    }
}

fn function_value() -> Result<i32, Exception> {
    "80a".parse::<i32>().map_err(Exception::from)
}
