use framework::exception;
use framework::exception::Exception;
use framework::log;
use serde::Deserializer;
use serde::de::DeserializeOwned;
use serde::de::DeserializeSeed;
use serde::de::Error as _;
use serde::de::MapAccess;
use serde::de::SeqAccess;
use serde::de::Visitor;
use serde::de::value::BorrowedStrDeserializer;
use serde::de::value::Error;
use serde::forward_to_deserialize_any;

use super::row_type::RowType;

// data is in the RowBinaryWithNames format, names of the columns followed by the rows
pub(crate) fn read_rows<T: DeserializeOwned>(data: &[u8], limit: usize) -> Result<Vec<T>, Exception> {
    let mut reader = RowReader { data, columns: vec![] };
    let count = reader.read_len()?;
    for _ in 0..count {
        let column = reader.read_str()?;
        reader.columns.push(column);
    }
    check_columns(RowType::of::<T>(), &reader.columns)?;

    let mut rows = vec![];
    while !reader.data.is_empty() && rows.len() < limit {
        rows.push(T::deserialize(&mut reader)?);
    }
    Ok(rows)
}

// RowBinary does not describe itself, a row of another shape would read the bytes of the wrong column
fn check_columns(row_type: RowType, columns: &[&str]) -> Result<(), Exception> {
    let matched = match row_type {
        RowType::Struct(fields) => {
            fields.len() == columns.len() && columns.iter().all(|column| fields.contains(column))
        }
        RowType::Tuple(len) => len == columns.len(),
        RowType::Value => columns.len() == 1,
    };
    if matched {
        Ok(())
    } else {
        // not in the message, which becomes the error response of an api
        log!("row_type={row_type:?}, columns={columns:?}");
        Err(exception!("row type does not match columns"))
    }
}

struct RowReader<'de> {
    data: &'de [u8],
    columns: Vec<&'de str>,
}

impl<'de> RowReader<'de> {
    fn read_bytes(&mut self, len: usize) -> Result<&'de [u8], Error> {
        let (bytes, rest) = self.data.split_at_checked(len).ok_or_else(end_of_data)?;
        self.data = rest;
        Ok(bytes)
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        let (bytes, rest) = self.data.split_first_chunk().ok_or_else(end_of_data)?;
        self.data = rest;
        Ok(*bytes)
    }

    // unsigned leb128
    fn read_len(&mut self) -> Result<usize, Error> {
        let mut len = 0;
        for shift in (0..usize::BITS).step_by(7) {
            let [byte] = self.read_array()?;
            len |= usize::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(len);
            }
        }
        Err(Error::custom("length is too long"))
    }

    fn read_str(&mut self) -> Result<&'de str, Error> {
        let len = self.read_len()?;
        str::from_utf8(self.read_bytes(len)?).map_err(Error::custom)
    }
}

macro_rules! read_number {
    ($($method:ident: $type:ty => $visit:ident,)*) => {
        $(fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
            visitor.$visit(<$type>::from_le_bytes(self.read_array()?))
        })*
    };
}

macro_rules! reject_number {
    ($($method:ident)*) => {
        $(fn $method<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, Error> {
            Err(Error::custom("number type is not supported in a row, use i32, i64, u64 or Decimal64"))
        })*
    };
}

impl<'de> Deserializer<'de> for &mut RowReader<'de> {
    type Error = Error;

    // i8 is for Enum8 and u16 for Date
    read_number! {
        deserialize_i8: i8 => visit_i8,
        deserialize_u16: u16 => visit_u16,
        deserialize_i32: i32 => visit_i32,
        deserialize_i64: i64 => visit_i64,
        deserialize_u64: u64 => visit_u64,
    }

    reject_number! {
        deserialize_i16 deserialize_i128 deserialize_u8 deserialize_u32 deserialize_u128
        deserialize_f32 deserialize_f64
    }

    fn deserialize_any<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, Error> {
        Err(Error::custom("type is not supported in a row"))
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let [value] = self.read_array()?;
        visitor.visit_bool(value != 0)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_borrowed_str(self.read_str()?)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let len = self.read_len()?;
        visitor.visit_borrowed_bytes(self.read_bytes(len)?)
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.read_array()? {
            [0] => visitor.visit_some(self),
            [1] => visitor.visit_none(),
            [value] => Err(Error::custom(format!("invalid null flag, value={value}"))),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(self, _name: &'static str, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let remaining = self.read_len()?;
        visitor.visit_seq(Elements { reader: self, remaining })
    }

    fn deserialize_tuple<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_seq(Elements { reader: self, remaining: len })
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let remaining = self.read_len()?;
        visitor.visit_map(Elements { reader: self, remaining })
    }

    // only a row is a struct: check_columns matched its fields, and a struct within takes no columns
    fn deserialize_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        if !self.columns.iter().all(|column| fields.contains(column)) {
            return Err(Error::custom(format!("type is not supported in a row, type={name}")));
        }
        visitor.visit_map(Fields { reader: self, index: 0 })
    }

    fn is_human_readable(&self) -> bool {
        false
    }

    forward_to_deserialize_any! { char unit unit_struct tuple_struct enum identifier ignored_any }
}

struct Elements<'a, 'de> {
    reader: &'a mut RowReader<'de>,
    remaining: usize,
}

impl<'de> SeqAccess<'de> for Elements<'_, 'de> {
    type Error = Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<Option<T::Value>, Error> {
        if self.remaining == 0 {
            return Ok(None);
        }
        self.remaining -= 1;
        seed.deserialize(&mut *self.reader).map(Some)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.remaining)
    }
}

impl<'de> MapAccess<'de> for Elements<'_, 'de> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(&mut self, seed: K) -> Result<Option<K::Value>, Error> {
        self.next_element_seed(seed)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Error> {
        seed.deserialize(&mut *self.reader)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.remaining)
    }
}

// the columns are the keys, so the order of the columns and of the fields can differ
struct Fields<'a, 'de> {
    reader: &'a mut RowReader<'de>,
    index: usize,
}

impl<'de> MapAccess<'de> for Fields<'_, 'de> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(&mut self, seed: K) -> Result<Option<K::Value>, Error> {
        let Some(column) = self.reader.columns.get(self.index) else { return Ok(None) };
        self.index += 1;
        seed.deserialize(BorrowedStrDeserializer::new(column)).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Error> {
        seed.deserialize(&mut *self.reader)
    }
}

fn end_of_data() -> Error {
    Error::custom("unexpected end of data, row type does not match columns")
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use serde::Deserialize;

    use super::read_rows;

    #[derive(Deserialize, Debug, PartialEq)]
    struct Entity {
        id: String,
        #[serde(rename = "type")]
        kind: i8,
        ref_id: Option<String>,
        stats: HashMap<String, u16>,
    }

    #[test]
    fn read_struct_in_column_order() {
        let data = b"\x04\x04type\x02id\x05stats\x06ref_id\xff\x01a\x01\x01k\x02\x01\x01\x01\x00\x00\x00\x01b";
        let rows: Vec<Entity> = read_rows(data, usize::MAX).unwrap();
        assert_eq!(
            rows,
            [
                Entity { id: "a".to_owned(), kind: -1, ref_id: None, stats: HashMap::from([("k".to_owned(), 258)]) },
                Entity { id: String::new(), kind: 1, ref_id: Some("b".to_owned()), stats: HashMap::new() },
            ]
        );
        assert_eq!(read_rows::<Entity>(data, 1).unwrap().len(), 1);
    }

    #[test]
    fn read_tuple_and_value() {
        let rows: Vec<(String, bool)> = read_rows(b"\x02\x01a\x01b\x01x\x01", usize::MAX).unwrap();
        assert_eq!(rows, [("x".to_owned(), true)]);

        let rows: Vec<Vec<i8>> = read_rows(b"\x01\x01a\x02\x01\x02\x00", usize::MAX).unwrap();
        assert_eq!(rows, [vec![1, 2], vec![]]);

        assert!(read_rows::<String>(b"\x01\x01a", usize::MAX).unwrap().is_empty());
    }

    #[test]
    fn reject_mismatched_columns() {
        let error = read_rows::<Entity>(b"\x01\x02id", usize::MAX).unwrap_err();
        assert!(error.message.starts_with("row type does not match columns"), "{error}");
        read_rows::<(String, String)>(b"\x01\x01a", usize::MAX).unwrap_err();
        read_rows::<String>(b"\x02\x01a\x01b", usize::MAX).unwrap_err();
    }

    #[test]
    fn reject_truncated_data() {
        let error = read_rows::<i64>(b"\x01\x01a\x01\x02", usize::MAX).unwrap_err();
        assert!(error.message.starts_with("unexpected end of data"), "{error}");
        read_rows::<String>(b"\x01\x01a\x05ab", usize::MAX).unwrap_err();
        read_rows::<i8>(b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff", usize::MAX).unwrap_err();
    }
    #[test]
    fn reject_number() {
        let error = read_rows::<u32>(b"\x01\x01a\x01\x00\x00\x00", usize::MAX).unwrap_err();
        assert_eq!(error.message, "number type is not supported in a row, use i32, i64, u64 or Decimal64");
    }
}
