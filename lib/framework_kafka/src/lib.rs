use std::marker::PhantomData;

pub mod consumer;
pub mod producer;

mod error_code {
    use framework::exception::ErrorCode;

    pub(crate) const KAFKA_INVALID_MESSAGE: ErrorCode = ErrorCode::new("KAFKA_INVALID_MESSAGE");
}

pub struct Topic<T> {
    pub name: &'static str,
    _marker: PhantomData<T>,
}

impl<T> Topic<T> {
    pub const fn new(name: &'static str) -> Topic<T> {
        Topic { name, _marker: PhantomData }
    }
}

type Header = &'static str;
const REF_ID: Header = "ref_id";
const CLIENT: Header = "client";
