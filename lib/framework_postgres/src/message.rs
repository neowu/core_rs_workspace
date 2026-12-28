mod error;
mod reader;
mod writer;

pub(crate) use error::ServerError;
pub(crate) use reader::Body;
pub(crate) use reader::MessageReader;
pub(crate) use writer::MessageWriter;

// a buffer that grew past it is not kept by a pooled connection
const MAX_BUFFER_SIZE: usize = 256 * 1024;
