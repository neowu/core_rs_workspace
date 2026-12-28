use framework::exception;
use framework::exception::Exception;
use uuid::Uuid;

use super::oid;

/// Reads a value of a column in the binary format.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be read from a postgres column",
    note = "number types are i32, i64 and f64, others are bool, String, Uuid, Date, DateTime and Json"
)]
pub trait ReadColumn: Sized {
    fn match_type(oid: u32) -> bool;

    fn read_column(value: &[u8]) -> Result<Self, Exception>;

    fn read_null() -> Result<Self, Exception> {
        Err(exception!("unexpected null, the field must be Option"))
    }
}

pub(super) fn read_array<const N: usize>(value: &[u8]) -> Result<[u8; N], Exception> {
    Ok(value.try_into()?)
}

macro_rules! read_number {
    ($($type:ty: $oid:ident,)*) => {
        $(impl ReadColumn for $type {
            fn match_type(oid: u32) -> bool {
                oid == oid::$oid
            }

            fn read_column(value: &[u8]) -> Result<$type, Exception> {
                Ok(<$type>::from_be_bytes(read_array(value)?))
            }
        })*
    };
}

read_number! {
    i32: INT4,
    i64: INT8,
    f64: FLOAT8,
}

impl ReadColumn for bool {
    fn match_type(oid: u32) -> bool {
        oid == oid::BOOL
    }

    fn read_column(value: &[u8]) -> Result<bool, Exception> {
        let [value] = read_array(value)?;
        Ok(value != 0)
    }
}

impl ReadColumn for String {
    fn match_type(oid: u32) -> bool {
        matches!(oid, oid::TEXT | oid::VARCHAR | oid::BPCHAR | oid::NAME)
    }

    fn read_column(value: &[u8]) -> Result<String, Exception> {
        Ok(str::from_utf8(value)?.to_owned())
    }
}

impl ReadColumn for Uuid {
    fn match_type(oid: u32) -> bool {
        oid == oid::UUID
    }

    fn read_column(value: &[u8]) -> Result<Uuid, Exception> {
        Ok(Uuid::from_bytes(read_array(value)?))
    }
}

impl<T: ReadColumn> ReadColumn for Option<T> {
    fn match_type(oid: u32) -> bool {
        T::match_type(oid)
    }

    fn read_column(value: &[u8]) -> Result<Option<T>, Exception> {
        T::read_column(value).map(Some)
    }

    fn read_null() -> Result<Option<T>, Exception> {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::ReadColumn as _;

    #[test]
    fn read_value() {
        assert_eq!(i32::read_column(b"\xff\xff\xff\xfe").unwrap(), -2);
        assert_eq!(i64::read_column(b"\0\0\0\0\0\0\0\x01").unwrap(), 1);
        assert_eq!(f64::read_column(b"\x3f\xf8\0\0\0\0\0\0").unwrap().to_bits(), 1.5_f64.to_bits());
        assert!(bool::read_column(b"\x01").unwrap());
        assert_eq!(String::read_column("界".as_bytes()).unwrap(), "界");
        assert_eq!(Uuid::read_column(Uuid::from_u128(1).as_bytes()).unwrap(), Uuid::from_u128(1));
        assert_eq!(<Option<i32>>::read_column(b"\0\0\0\x01").unwrap(), Some(1));

        i32::read_column(b"\0").unwrap_err();
        String::read_column(b"\xff").unwrap_err();
    }

    #[test]
    fn read_null() {
        assert_eq!(<Option<i32>>::read_null().unwrap(), None);
        assert_eq!(i32::read_null().unwrap_err().message, "unexpected null, the field must be Option");
    }
}
