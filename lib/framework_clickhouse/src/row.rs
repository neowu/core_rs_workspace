use std::any;
use std::fmt;
use std::fmt::Debug;
use std::fmt::Formatter;

use framework::exception::Exception;

use crate::column::ColumnReader;
use crate::column::ColumnWriter;
use crate::column::ReadColumn;
use crate::column::match_type;

mod reader;
mod writer;

pub(crate) use reader::read_rows;
pub(crate) use writer::RowWriter;

/// A row of a table, derived by `#[derive(ClickHouseRow)]` with `#[table]`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be inserted into clickhouse",
    note = "a row that is inserted has #[derive(ClickHouseRow)] and #[table(name = \"..\")]"
)]
pub trait InsertRow {
    const TABLE: &'static str;
    const COLUMNS: &'static [&'static str];

    // writes the columns in the order of COLUMNS
    fn write_row(&self, writer: &mut ColumnWriter) -> Result<(), Exception>;
}

/// What a query returns: a struct with `#[derive(ClickHouseRow)]` that owns its data, or the value of the only column.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be selected from clickhouse",
    note = "a struct that is selected has #[derive(ClickHouseRow)] and owns its data, a struct with a lifetime is only inserted"
)]
pub trait SelectRow: Sized {
    const TYPE: RowType;

    // `fields` has the index of the field each returned column is for, only a struct needs it
    fn read_row(reader: &mut ColumnReader<'_>, fields: &[usize]) -> Result<Self, Exception>;
}

#[derive(Debug, Clone, Copy)]
pub enum RowType {
    // a struct, matched with the columns by name
    Struct(&'static [(&'static str, FieldType)]),
    // anything else is the value of the only column
    Value(FieldType),
}

/// The rust type a column is read into.
#[derive(Clone, Copy)]
pub struct FieldType {
    name: fn() -> &'static str,
    matches: fn(&str) -> bool,
}

impl FieldType {
    // lint: expect(unused_pub) called by the code #[derive(ClickHouseRow)] generates
    pub const fn of<T: ReadColumn>() -> FieldType {
        FieldType { name: any::type_name::<T>, matches: match_type::<T> }
    }

    fn matches(self, column_type: &str) -> bool {
        (self.matches)(column_type)
    }
}

impl Debug for FieldType {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str((self.name)())
    }
}

impl<T: ReadColumn> SelectRow for T {
    const TYPE: RowType = RowType::Value(FieldType::of::<T>());

    fn read_row(reader: &mut ColumnReader<'_>, _fields: &[usize]) -> Result<T, Exception> {
        T::read_column(reader)
    }
}
