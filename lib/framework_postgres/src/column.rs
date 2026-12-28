use std::fmt::Debug;

use framework::exception::Exception;

mod json;
mod reader;
mod time;
mod writer;

pub use json::Json;
pub use reader::ReadColumn;
pub use writer::WriteColumn;
pub(crate) use writer::write_sized;

/// A param of a statement: any type that [`WriteColumn`] is implemented for, or a `Vec` / slice of one for
/// `= ANY($1)`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be a postgres query param",
    note = "number types are i32, i64 and f64, others are bool, String, Uuid, Date, DateTime, Json, and Option / Vec of them"
)]
pub trait QueryParam: Debug + Send + Sync {
    #[doc(hidden)]
    fn oid(&self) -> u32;

    #[doc(hidden)]
    fn write(&self, buf: &mut Vec<u8>) -> Result<(), Exception>;
}

impl<T: WriteColumn> QueryParam for T {
    fn oid(&self) -> u32 {
        T::OID
    }

    fn write(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        self.write_column(buf)
    }
}

// TODO: remove type not needed
// the oid of a built-in type is fixed, from pg_type.dat
mod oid {
    pub(super) const BOOL: u32 = 16;
    pub(super) const NAME: u32 = 19;
    pub(super) const INT8: u32 = 20;
    pub(super) const INT4: u32 = 23;
    pub(super) const TEXT: u32 = 25;
    pub(super) const JSON: u32 = 114;
    pub(super) const FLOAT8: u32 = 701;
    pub(super) const BOOL_ARRAY: u32 = 1000;
    pub(super) const INT4_ARRAY: u32 = 1007;
    pub(super) const TEXT_ARRAY: u32 = 1009;
    pub(super) const INT8_ARRAY: u32 = 1016;
    pub(super) const FLOAT8_ARRAY: u32 = 1022;
    pub(super) const BPCHAR: u32 = 1042;
    pub(super) const VARCHAR: u32 = 1043;
    pub(super) const DATE: u32 = 1082;
    pub(super) const DATE_ARRAY: u32 = 1182;
    pub(super) const TIMESTAMPTZ: u32 = 1184;
    pub(super) const TIMESTAMPTZ_ARRAY: u32 = 1185;
    pub(super) const UUID: u32 = 2950;
    pub(super) const UUID_ARRAY: u32 = 2951;
    pub(super) const JSONB: u32 = 3802;
    pub(super) const JSONB_ARRAY: u32 = 3807;
}
