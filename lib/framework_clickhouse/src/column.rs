use framework::time::Date;

mod reader;
mod writer;

pub use reader::ColumnReader;
pub use reader::ReadColumn;
pub(crate) use reader::match_type;
pub(crate) use reader::type_args;
pub use writer::ArrayWriter;
pub use writer::ColumnWriter;
pub use writer::MapWriter;
pub use writer::WriteColumn;

// a Date column counts days from it
const EPOCH: Date = Date::new(1970, 1, 1);
