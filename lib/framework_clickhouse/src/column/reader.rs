use std::collections::HashMap;
use std::hash::BuildHasher;
use std::hash::Hash;

use framework::exception;
use framework::exception::Exception;
use framework::time::Date;
use framework::time::DateTime;

/// Reads what [`WriteColumn`](crate::WriteColumn) writes, into a type that owns its data.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be read from a clickhouse column",
    note = "number types are i32, i64, u64 and Decimal64, an enum derives Enum8, and a row that is read owns its data"
)]
pub trait ReadColumn: Sized {
    // whether the server type, e.g. `Array(Int32)`, has the bytes and the meaning of this type
    fn match_type(column_type: &str) -> bool;

    fn read_column(reader: &mut ColumnReader<'_>) -> Result<Self, Exception>;
}

pub struct ColumnReader<'a> {
    pub(crate) data: &'a [u8],
}

impl<'a> ColumnReader<'a> {
    // called by the code #[derive(Enum8)] generates
    pub fn __read_enum8<T>(&mut self, variant: impl FnOnce(i8) -> Option<T>) -> Result<T, Exception> {
        let value = i8::from_le_bytes(self.read_array()?);
        variant(value).ok_or_else(|| exception!("unknown enum value, value={value}"))
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N], Exception> {
        let (bytes, rest) = self.data.split_first_chunk().ok_or_else(end_of_data)?;
        self.data = rest;
        Ok(*bytes)
    }

    // unsigned leb128
    pub(crate) fn read_len(&mut self) -> Result<usize, Exception> {
        let mut len = 0;
        for shift in (0..usize::BITS).step_by(7) {
            let [byte] = self.read_array()?;
            len |= usize::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(len);
            }
        }
        Err(exception!("length is too long"))
    }

    pub(crate) fn read_str(&mut self) -> Result<&'a str, Exception> {
        let len = self.read_len()?;
        let (bytes, rest) = self.data.split_at_checked(len).ok_or_else(end_of_data)?;
        self.data = rest;
        Ok(str::from_utf8(bytes)?)
    }

    // an item is at least one byte, so a wrong length doesn't allocate more than the data can hold
    fn capacity(&self, len: usize) -> usize {
        len.min(self.data.len())
    }
}

fn end_of_data() -> Exception {
    exception!("unexpected end of data, row type does not match columns")
}

// LowCardinality is only how the server stores a column, its values are written as the type within
pub(crate) fn match_type<T: ReadColumn>(column_type: &str) -> bool {
    T::match_type(type_args(column_type, "LowCardinality").unwrap_or(column_type))
}

// e.g. `String` of `Array(String)`
pub(crate) fn type_args<'a>(column_type: &'a str, name: &str) -> Option<&'a str> {
    column_type.strip_prefix(name)?.strip_prefix('(')?.strip_suffix(')')
}

// splits the types of a Map at the comma between them, a type can have commas and quoted names of its own
fn split_key_value(args: &str) -> Option<(&str, &str)> {
    let mut depth = 0;
    let mut quoted = false;
    let mut escaped = false;
    for (index, char) in args.char_indices() {
        if quoted {
            quoted = escaped || char != '\'';
            escaped = !escaped && char == '\\';
            continue;
        }
        match char {
            '\'' => quoted = true,
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => return Some((&args[..index], args[index + 1..].trim_start())),
            _ => {}
        }
    }
    None
}

fn match_map<K: ReadColumn, V: ReadColumn>(column_type: &str) -> bool {
    type_args(column_type, "Map")
        .and_then(split_key_value)
        .is_some_and(|(key, value)| match_type::<K>(key) && match_type::<V>(value))
}

macro_rules! read_number {
    ($($type:ty: $name:literal,)*) => {
        $(impl ReadColumn for $type {
            fn match_type(column_type: &str) -> bool {
                column_type == $name
            }

            fn read_column(reader: &mut ColumnReader<'_>) -> Result<$type, Exception> {
                Ok(<$type>::from_le_bytes(reader.read_array()?))
            }
        })*
    };
}

read_number! {
    i32: "Int32",
    i64: "Int64",
    u64: "UInt64",
}

// a comparison returns UInt8
impl ReadColumn for bool {
    fn match_type(column_type: &str) -> bool {
        matches!(column_type, "Bool" | "UInt8")
    }

    fn read_column(reader: &mut ColumnReader<'_>) -> Result<bool, Exception> {
        let [value] = reader.read_array()?;
        Ok(value != 0)
    }
}

impl ReadColumn for String {
    fn match_type(column_type: &str) -> bool {
        column_type == "String"
    }

    fn read_column(reader: &mut ColumnReader<'_>) -> Result<String, Exception> {
        Ok(reader.read_str()?.to_owned())
    }
}

impl ReadColumn for Date {
    fn match_type(column_type: &str) -> bool {
        column_type == "Date"
    }

    fn read_column(reader: &mut ColumnReader<'_>) -> Result<Date, Exception> {
        let days = u16::from_le_bytes(reader.read_array()?);
        super::EPOCH.add_days(i64::from(days))
    }
}

impl ReadColumn for DateTime {
    // the timezone is only how the server renders it
    fn match_type(column_type: &str) -> bool {
        type_args(column_type, "DateTime64").is_some_and(|args| args == "3" || args.starts_with("3,"))
    }

    fn read_column(reader: &mut ColumnReader<'_>) -> Result<DateTime, Exception> {
        let millis = i64::read_column(reader)?;
        DateTime::from_unix_timestamp_nanos(i128::from(millis) * 1_000_000)
    }
}

impl<T: ReadColumn> ReadColumn for Option<T> {
    fn match_type(column_type: &str) -> bool {
        type_args(column_type, "Nullable").is_some_and(match_type::<T>)
    }

    fn read_column(reader: &mut ColumnReader<'_>) -> Result<Option<T>, Exception> {
        match reader.read_array()? {
            [0] => Ok(Some(T::read_column(reader)?)),
            [1] => Ok(None),
            [value] => Err(exception!("invalid null flag, value={value}")),
        }
    }
}

impl<T: ReadColumn> ReadColumn for Vec<T> {
    fn match_type(column_type: &str) -> bool {
        type_args(column_type, "Array").is_some_and(match_type::<T>)
    }

    fn read_column(reader: &mut ColumnReader<'_>) -> Result<Vec<T>, Exception> {
        let len = reader.read_len()?;
        let mut values = Vec::with_capacity(reader.capacity(len));
        for _ in 0..len {
            values.push(T::read_column(reader)?);
        }
        Ok(values)
    }
}

// a Map column, keeps the order and a repeated key
impl<K: ReadColumn, V: ReadColumn> ReadColumn for Vec<(K, V)> {
    fn match_type(column_type: &str) -> bool {
        match_map::<K, V>(column_type)
    }

    fn read_column(reader: &mut ColumnReader<'_>) -> Result<Vec<(K, V)>, Exception> {
        let len = reader.read_len()?;
        let mut entries = Vec::with_capacity(reader.capacity(len));
        for _ in 0..len {
            entries.push((K::read_column(reader)?, V::read_column(reader)?));
        }
        Ok(entries)
    }
}

impl<K: ReadColumn + Eq + Hash, V: ReadColumn, S: BuildHasher + Default> ReadColumn for HashMap<K, V, S> {
    fn match_type(column_type: &str) -> bool {
        match_map::<K, V>(column_type)
    }

    fn read_column(reader: &mut ColumnReader<'_>) -> Result<HashMap<K, V, S>, Exception> {
        let len = reader.read_len()?;
        let mut map = HashMap::with_capacity_and_hasher(reader.capacity(len), S::default());
        for _ in 0..len {
            map.insert(K::read_column(reader)?, V::read_column(reader)?);
        }
        Ok(map)
    }
}

#[cfg(test)]
mod tests {
    use std::any;
    use std::collections::HashMap;
    use std::fmt::Debug;

    use framework::time::Date;
    use framework::time::DateTime;

    use super::ColumnReader;
    use super::ReadColumn;
    use super::match_type;
    use super::split_key_value;
    use crate::column::ColumnWriter;
    use crate::column::WriteColumn;
    use crate::types::Decimal64;

    #[track_caller]
    fn assert_round_trip<T: ReadColumn + WriteColumn + Debug + PartialEq>(value: &T) {
        let mut writer = ColumnWriter { buf: vec![] };
        value.write_column(&mut writer).unwrap();
        let mut reader = ColumnReader { data: &writer.buf };
        assert_eq!(T::read_column(&mut reader).unwrap(), *value);
        assert!(reader.data.is_empty());
    }

    #[track_caller]
    fn assert_type<T: ReadColumn>(matched: &[&str], mismatched: &[&str]) {
        let name = any::type_name::<T>();
        for column_type in matched {
            assert!(match_type::<T>(column_type), "{name} must match {column_type}");
        }
        for column_type in mismatched {
            assert!(!match_type::<T>(column_type), "{name} must not match {column_type}");
        }
    }

    #[test]
    fn match_value() {
        assert_type::<i32>(&["Int32"], &["UInt32", "Float32", "Int64", "Nullable(Int32)"]);
        assert_type::<i64>(&["Int64"], &["UInt64", "Float64", "DateTime64(3)", "Decimal(18, 6)"]);
        assert_type::<u64>(&["UInt64"], &["Int64"]);
        assert_type::<bool>(&["Bool", "UInt8"], &["Int8"]);
        assert_type::<String>(&["String", "LowCardinality(String)"], &["FixedString(8)", "Nullable(String)"]);
        assert_type::<Date>(&["Date"], &["Date32", "DateTime"]);
        assert_type::<DateTime>(
            &["DateTime64(3)", "DateTime64(3, 'UTC')"],
            &["DateTime", "DateTime64(6)", "DateTime64(6, 'UTC')", "Int64"],
        );
        assert_type::<Decimal64<6>>(
            &["Decimal(18, 6)", "Decimal(10, 6)"],
            &["Decimal(18, 3)", "Decimal(38, 6)", "Decimal(9, 6)", "Int64"],
        );
    }

    #[test]
    fn match_nested() {
        assert_type::<Option<String>>(&["Nullable(String)", "LowCardinality(Nullable(String))"], &["String"]);
        assert_type::<Vec<Option<i32>>>(&["Array(Nullable(Int32))"], &["Array(Int32)", "Int32"]);

        let mismatched = ["Map(String, String)", "Map(Int64, Decimal(18, 3))", "Array(String)"];
        assert_type::<HashMap<String, Decimal64<3>>>(&["Map(LowCardinality(String), Decimal(18, 3))"], &mismatched);
        assert_type::<Vec<(String, Decimal64<3>)>>(&["Map(LowCardinality(String), Decimal(18, 3))"], &mismatched);
        assert_type::<HashMap<String, Vec<String>>>(&["Map(String, Array(LowCardinality(String)))"], &[]);
    }

    #[test]
    fn split_map() {
        assert_eq!(split_key_value("Decimal(18, 6), String"), Some(("Decimal(18, 6)", "String")));
        let key = r"Enum8('a, (b\'' = 1, 'c\\' = 2)";
        assert_eq!(split_key_value(&format!("{key}, Map(String, Bool)")), Some((key, "Map(String, Bool)")));
        assert_eq!(split_key_value("String"), None);
    }

    #[test]
    fn round_trip() {
        assert_round_trip(&i32::MIN);
        assert_round_trip(&i64::MIN);
        assert_round_trip(&u64::MAX);
        assert_round_trip(&true);
        assert_round_trip(&"世界".repeat(100));
        assert_round_trip(&Date::new(2149, 6, 6));
        assert_round_trip(&DateTime::parse("1969-12-31T23:59:59.999Z").unwrap());
        assert_round_trip(&Some("a".to_owned()));
        assert_round_trip(&None::<i32>);
        assert_round_trip(&vec![vec![1, 2], vec![]]);
        assert_round_trip(&vec![("b".to_owned(), 1), ("a".to_owned(), 2), ("b".to_owned(), 3)]);
        assert_round_trip(&HashMap::from([("a".to_owned(), vec![1]), ("b".to_owned(), vec![])]));
    }

    #[test]
    fn reject_bad_data() {
        let error = i64::read_column(&mut ColumnReader { data: b"\x01\x02" }).unwrap_err();
        assert_eq!(error.message, "unexpected end of data, row type does not match columns");
        String::read_column(&mut ColumnReader { data: b"\x05ab" }).unwrap_err();
        Vec::<i32>::read_column(&mut ColumnReader { data: b"\xff\xff\xff\xff\xff\x7f\x01" }).unwrap_err();
        String::read_column(&mut ColumnReader { data: &[0xff; 11] }).unwrap_err();
        Option::<bool>::read_column(&mut ColumnReader { data: b"\x02\x01" }).unwrap_err();
    }
}
