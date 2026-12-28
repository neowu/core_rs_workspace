use std::fmt::Debug;

use framework::exception::Exception;
use uuid::Uuid;

use super::oid;

/// A value of a column in the binary format, implemented only for the types a column can be, see spec/postgres.md.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be written to a postgres column",
    note = "number types are i32, i64 and f64, others are bool, String, Uuid, Date, DateTime and Json"
)]
// lint: expect(unused_pub) api for other workspaces
pub trait WriteColumn: Debug + Send + Sync {
    const OID: u32;
    // of the type whose elements are this one
    const ARRAY_OID: u32;

    // writes the size and the value, or the size -1 for null
    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception>;
}

// writes the size of what `write` appends before it
pub(crate) fn write_sized(
    buf: &mut Vec<u8>,
    write: impl FnOnce(&mut Vec<u8>) -> Result<(), Exception>,
) -> Result<(), Exception> {
    let start = buf.len();
    buf.extend([0; 4]);
    write(buf)?;
    let size = i32::try_from(buf.len() - start - 4)?;
    buf[start..start + 4].copy_from_slice(&size.to_be_bytes());
    Ok(())
}

pub(super) fn write_bytes(buf: &mut Vec<u8>, bytes: &[u8]) -> Result<(), Exception> {
    buf.extend(i32::try_from(bytes.len())?.to_be_bytes());
    buf.extend(bytes);
    Ok(())
}

macro_rules! write_number {
    ($($type:ty: $oid:ident $array_oid:ident,)*) => {
        $(impl WriteColumn for $type {
            const OID: u32 = oid::$oid;
            const ARRAY_OID: u32 = oid::$array_oid;

            fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
                write_bytes(buf, &self.to_be_bytes())
            }
        })*
    };
}

write_number! {
    i32: INT4 INT4_ARRAY,
    i64: INT8 INT8_ARRAY,
    f64: FLOAT8 FLOAT8_ARRAY,
}

impl WriteColumn for bool {
    const OID: u32 = oid::BOOL;
    const ARRAY_OID: u32 = oid::BOOL_ARRAY;

    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        write_bytes(buf, &[u8::from(*self)])
    }
}

impl WriteColumn for str {
    const OID: u32 = oid::TEXT;
    const ARRAY_OID: u32 = oid::TEXT_ARRAY;

    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        write_bytes(buf, self.as_bytes())
    }
}

impl WriteColumn for String {
    const OID: u32 = str::OID;
    const ARRAY_OID: u32 = str::ARRAY_OID;

    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        self.as_str().write_column(buf)
    }
}

impl WriteColumn for Uuid {
    const OID: u32 = oid::UUID;
    const ARRAY_OID: u32 = oid::UUID_ARRAY;

    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        write_bytes(buf, self.as_bytes())
    }
}

impl<T: WriteColumn + ?Sized> WriteColumn for &T {
    const OID: u32 = T::OID;
    const ARRAY_OID: u32 = T::ARRAY_OID;

    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        (**self).write_column(buf)
    }
}

impl<T: WriteColumn> WriteColumn for Option<T> {
    const OID: u32 = T::OID;
    const ARRAY_OID: u32 = T::ARRAY_OID;

    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        if let Some(value) = self {
            value.write_column(buf)
        } else {
            buf.extend((-1_i32).to_be_bytes());
            Ok(())
        }
    }
}

impl<T: WriteColumn> WriteColumn for [T] {
    const OID: u32 = T::ARRAY_OID;
    const ARRAY_OID: u32 = panic!("an array of arrays is not supported");

    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        write_sized(buf, |buf| {
            let dimensions = i32::from(!self.is_empty());
            buf.extend(dimensions.to_be_bytes());
            buf.extend(0_i32.to_be_bytes()); // flags, the server looks for nulls itself
            buf.extend(T::OID.to_be_bytes());
            if !self.is_empty() {
                buf.extend(i32::try_from(self.len())?.to_be_bytes());
                buf.extend(1_i32.to_be_bytes()); // index of the first item
            }
            for item in self {
                item.write_column(buf)?;
            }
            Ok(())
        })
    }
}

impl<T: WriteColumn> WriteColumn for Vec<T> {
    const OID: u32 = <[T]>::OID;
    const ARRAY_OID: u32 = <[T]>::ARRAY_OID;

    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        self.as_slice().write_column(buf)
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::WriteColumn;

    fn write<T: WriteColumn + ?Sized>(value: &T) -> Vec<u8> {
        let mut buf = vec![];
        value.write_column(&mut buf).unwrap();
        buf
    }

    #[test]
    fn write_value() {
        assert_eq!(write(&-2_i32), b"\0\0\0\x04\xff\xff\xff\xfe");
        assert_eq!(write(&1_i64), b"\0\0\0\x08\0\0\0\0\0\0\0\x01");
        assert_eq!(write(&1.5), b"\0\0\0\x08\x3f\xf8\0\0\0\0\0\0");
        assert_eq!(write(&true), b"\0\0\0\x01\x01");
        assert_eq!(write("界"), b"\0\0\0\x03\xe7\x95\x8c");
        assert_eq!(write(&String::new()), b"\0\0\0\0");
        assert_eq!(write(&&Some("a")), b"\0\0\0\x01a");
        assert_eq!(write(&None::<String>), b"\xff\xff\xff\xff");
        assert_eq!(write(&Uuid::from_u128(1)), b"\0\0\0\x10\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x01");
    }

    #[test]
    fn write_array() {
        assert_eq!(
            write(&vec![Some(7), None]),
            b"\0\0\0\x20\0\0\0\x01\0\0\0\0\0\0\0\x17\0\0\0\x02\0\0\0\x01\0\0\0\x04\0\0\0\x07\xff\xff\xff\xff"
        );
        assert_eq!(write::<[i32]>(&[]), b"\0\0\0\x0c\0\0\0\0\0\0\0\0\0\0\0\x17");
    }

    #[test]
    fn oid() {
        assert_eq!(<Vec<Option<String>>>::OID, 1009);
        assert_eq!(<Option<i64>>::OID, 20);
    }
}
