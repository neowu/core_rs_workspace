use std::borrow::Cow;
use std::collections::HashMap;

use framework::exception;
use framework::exception::Exception;
use framework::time::Date;
use framework::time::DateTime;

/// A value of a column in RowBinary, implemented only for the types a column can be, see spec/clickhouse.md.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be written to a clickhouse column",
    note = "number types are i32, i64, u64 and Decimal64, an enum derives Enum8"
)]
pub trait WriteColumn {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception>;
}

pub struct ColumnWriter {
    pub(crate) buf: Vec<u8>,
}

impl ColumnWriter {
    // the entries are counted as they are written, so a view that filters or merges doesn't iterate twice
    pub fn write_map(
        &mut self,
        write: impl FnOnce(&mut MapWriter<'_>) -> Result<(), Exception>,
    ) -> Result<(), Exception> {
        let start = self.reserve_len();
        let mut map = MapWriter { writer: self, len: 0 };
        write(&mut map)?;
        let len = map.len;
        self.set_len(start, len);
        Ok(())
    }

    pub fn write_array(
        &mut self,
        write: impl FnOnce(&mut ArrayWriter<'_>) -> Result<(), Exception>,
    ) -> Result<(), Exception> {
        let start = self.reserve_len();
        let mut array = ArrayWriter { writer: self, len: 0 };
        write(&mut array)?;
        let len = array.len;
        self.set_len(start, len);
        Ok(())
    }

    // called by the code #[derive(Enum8)] generates
    pub fn __write_enum8(&mut self, value: i8) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    // unsigned leb128
    fn write_len(&mut self, len: usize) {
        let mut len = len;
        while len >= 0x80 {
            self.buf.push(len as u8 | 0x80);
            len >>= 7;
        }
        self.buf.push(len as u8);
    }

    // one byte is enough for a length up to 127
    fn reserve_len(&mut self) -> usize {
        self.buf.push(0);
        self.buf.len() - 1
    }

    fn set_len(&mut self, start: usize, len: usize) {
        if len < 0x80 {
            self.buf[start] = len as u8;
        } else {
            let mut writer = ColumnWriter { buf: vec![] };
            writer.write_len(len);
            self.buf.splice(start..=start, writer.buf);
        }
    }
}

pub struct MapWriter<'a> {
    writer: &'a mut ColumnWriter,
    len: usize,
}

impl MapWriter<'_> {
    pub fn entry<K: WriteColumn + ?Sized, V: WriteColumn + ?Sized>(
        &mut self,
        key: &K,
        value: &V,
    ) -> Result<(), Exception> {
        self.len += 1;
        key.write_column(self.writer)?;
        value.write_column(self.writer)
    }
}

pub struct ArrayWriter<'a> {
    writer: &'a mut ColumnWriter,
    len: usize,
}

impl ArrayWriter<'_> {
    pub fn item<T: WriteColumn + ?Sized>(&mut self, value: &T) -> Result<(), Exception> {
        self.len += 1;
        value.write_column(self.writer)
    }
}

macro_rules! write_number {
    ($($type:ty)*) => {
        $(impl WriteColumn for $type {
            fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
                writer.buf.extend_from_slice(&self.to_le_bytes());
                Ok(())
            }
        })*
    };
}

write_number! { i32 i64 u64 }

impl WriteColumn for bool {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.buf.push(u8::from(*self));
        Ok(())
    }
}

impl WriteColumn for str {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_len(self.len());
        writer.buf.extend_from_slice(self.as_bytes());
        Ok(())
    }
}

impl WriteColumn for String {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        self.as_str().write_column(writer)
    }
}

impl WriteColumn for Cow<'_, str> {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        self.as_ref().write_column(writer)
    }
}

// Date column, u16 days since 1970-01-01; the server clamps a date out of range instead of failing
impl WriteColumn for Date {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        let days =
            u16::try_from(*self - super::EPOCH).map_err(|_err| exception!("date is out of range, date={self:?}"))?;
        writer.buf.extend_from_slice(&days.to_le_bytes());
        Ok(())
    }
}

// DateTime64(3) column
impl WriteColumn for DateTime {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        self.unix_timestamp_millis().write_column(writer)
    }
}

impl<T: WriteColumn> WriteColumn for Option<T> {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        if let Some(value) = self {
            writer.buf.push(0);
            value.write_column(writer)
        } else {
            writer.buf.push(1);
            Ok(())
        }
    }
}

impl<T: WriteColumn> WriteColumn for [T] {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_len(self.len());
        for value in self {
            value.write_column(writer)?;
        }
        Ok(())
    }
}

// a Map column, in the order of the pairs; a tuple is not a column, so this doesn't overlap [T]
impl<K: WriteColumn, V: WriteColumn> WriteColumn for [(K, V)] {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_len(self.len());
        for (key, value) in self {
            key.write_column(writer)?;
            value.write_column(writer)?;
        }
        Ok(())
    }
}

impl<T> WriteColumn for Vec<T>
where
    [T]: WriteColumn,
{
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        self.as_slice().write_column(writer)
    }
}

impl<K: WriteColumn, V: WriteColumn, S> WriteColumn for HashMap<K, V, S> {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_len(self.len());
        for (key, value) in self {
            key.write_column(writer)?;
            value.write_column(writer)?;
        }
        Ok(())
    }
}

impl<T: WriteColumn + ?Sized> WriteColumn for &T {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        (**self).write_column(writer)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use framework::time::Date;
    use framework::time::DateTime;

    use super::ColumnWriter;
    use super::WriteColumn;

    fn write<T: WriteColumn + ?Sized>(value: &T) -> Vec<u8> {
        let mut writer = ColumnWriter { buf: vec![] };
        value.write_column(&mut writer).unwrap();
        writer.buf
    }

    #[test]
    fn write_column() {
        assert_eq!(write(&-2_i32), [0xfe, 0xff, 0xff, 0xff]);
        assert_eq!(write(&1_i64), [1, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(write(&u64::MAX), [0xff; 8]);
        assert_eq!(write(&true), [1]);
        assert_eq!(write("ab"), b"\x02ab");
        assert_eq!(write(&Some("a")), b"\x00\x01a");
        assert_eq!(write(&None::<&str>), [1]);
        assert_eq!(write(&vec!["a", ""]), b"\x02\x01a\x00");
        assert_eq!(write(&vec![("b", true), ("a", false)]), b"\x02\x01b\x01\x01a\x00");
        assert_eq!(write(&HashMap::from([("a", true)])), b"\x01\x01a\x01");
        assert_eq!(write(&DateTime::parse("1970-01-01T00:00:00.258Z").unwrap()), [2, 1, 0, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn write_date() {
        assert_eq!(write(&Date::new(1970, 1, 1)), [0, 0]);
        assert_eq!(write(&Date::new(2149, 6, 6)), [0xff, 0xff]);

        for date in [Date::new(1969, 12, 31), Date::new(2149, 6, 7)] {
            let error = date.write_column(&mut ColumnWriter { buf: vec![] }).unwrap_err();
            assert_eq!(error.message, format!("date is out of range, date={date:?}"));
        }
    }

    #[test]
    fn write_len() {
        for (len, expected) in [(0, vec![0]), (127, vec![0x7f]), (128, vec![0x80, 1]), (0x4000, vec![0x80, 0x80, 1])] {
            let mut writer = ColumnWriter { buf: vec![] };
            writer.write_len(len);
            assert_eq!(writer.buf, expected);
        }
    }

    // the same bytes as a slice, whose length is known first
    #[test]
    fn write_counted_entries() {
        for len in [0, 1, 127, 128, 0x4000] {
            let entries: Vec<(i32, bool)> = (0..len).map(|key| (key, true)).collect();
            let mut writer = ColumnWriter { buf: vec![9] };
            writer.write_map(|map| entries.iter().try_for_each(|(key, value)| map.entry(key, value))).unwrap();
            assert_eq!(writer.buf[1..], write(&entries));

            let items: Vec<i32> = (0..len).collect();
            let mut writer = ColumnWriter { buf: vec![9] };
            writer.write_array(|array| items.iter().try_for_each(|item| array.item(item))).unwrap();
            assert_eq!(writer.buf[1..], write(&items));
        }
    }
}
