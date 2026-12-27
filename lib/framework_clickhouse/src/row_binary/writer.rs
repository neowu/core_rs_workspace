use std::io::Write as _;

use framework::exception;
use framework::exception::Exception;
use lz4_flex::frame::FrameEncoder;
use serde::Serialize;
use serde::Serializer;
use serde::de::value::Error;
use serde::ser::Error as _;
use serde::ser::Impossible;
use serde::ser::SerializeMap;
use serde::ser::SerializeSeq;
use serde::ser::SerializeStruct;
use serde::ser::SerializeTuple;

const FLUSH_SIZE: usize = 64 * 1024;

// rows are compressed as they are written, so a batch is held only compressed;
// the columns are the fields of the first row, as serde names them
pub(crate) struct RowWriter {
    buf: Vec<u8>,
    in_row: bool,
    rows: usize,
    bytes: usize,
    columns: Vec<&'static str>,
    encoder: FrameEncoder<Vec<u8>>,
}

pub(crate) struct Rows {
    pub(crate) columns: Vec<&'static str>,
    // size before compression
    pub(crate) bytes: usize,
    pub(crate) lz4: Vec<u8>,
}

impl RowWriter {
    pub(crate) fn new() -> RowWriter {
        RowWriter {
            buf: Vec::with_capacity(FLUSH_SIZE * 2),
            in_row: false,
            rows: 0,
            bytes: 0,
            columns: vec![],
            encoder: FrameEncoder::new(vec![]),
        }
    }

    pub(crate) fn write<T: Serialize>(&mut self, row: &T) -> Result<(), Exception> {
        row.serialize(&mut *self)?;
        if self.columns.is_empty() {
            return Err(exception!("row must be a struct"));
        }
        self.rows += 1;
        if self.buf.len() >= FLUSH_SIZE {
            self.flush()?;
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<Rows, Exception> {
        self.flush()?;
        Ok(Rows { columns: self.columns, bytes: self.bytes, lz4: self.encoder.finish()? })
    }

    fn flush(&mut self) -> Result<(), Exception> {
        self.encoder.write_all(&self.buf)?;
        self.bytes += self.buf.len();
        self.buf.clear();
        Ok(())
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

    fn write_seq_len(&mut self, len: Option<usize>) -> Result<(), Error> {
        self.write_len(len.ok_or_else(|| Error::custom("length must be known"))?);
        Ok(())
    }
}

macro_rules! write_number {
    ($($method:ident: $type:ty,)*) => {
        $(fn $method(self, value: $type) -> Result<(), Error> {
            self.buf.extend_from_slice(&value.to_le_bytes());
            Ok(())
        })*
    };
}

macro_rules! reject_number {
    ($($method:ident: $type:ty,)*) => {
        $(fn $method(self, _value: $type) -> Result<(), Error> {
            Err(Error::custom("number type is not supported in a row, use i32, i64, u64 or Decimal64"))
        })*
    };
}

impl<'a> Serializer for &'a mut RowWriter {
    type Ok = ();
    type Error = Error;
    type SerializeSeq = &'a mut RowWriter;
    type SerializeTuple = &'a mut RowWriter;
    type SerializeTupleStruct = Impossible<(), Error>;
    type SerializeTupleVariant = Impossible<(), Error>;
    type SerializeMap = &'a mut RowWriter;
    type SerializeStruct = &'a mut RowWriter;
    type SerializeStructVariant = Impossible<(), Error>;

    // i8 is for Enum8 and u16 for Date
    write_number! {
        serialize_i8: i8,
        serialize_u16: u16,
        serialize_i32: i32,
        serialize_i64: i64,
        serialize_u64: u64,
    }

    reject_number! {
        serialize_i16: i16,
        serialize_i128: i128,
        serialize_u8: u8,
        serialize_u32: u32,
        serialize_u128: u128,
        serialize_f32: f32,
        serialize_f64: f64,
    }

    fn serialize_bool(self, value: bool) -> Result<(), Error> {
        self.buf.push(u8::from(value));
        Ok(())
    }

    fn serialize_char(self, _value: char) -> Result<(), Error> {
        Err(unsupported("char"))
    }

    fn serialize_str(self, value: &str) -> Result<(), Error> {
        self.serialize_bytes(value.as_bytes())
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<(), Error> {
        self.write_len(value.len());
        self.buf.extend_from_slice(value);
        Ok(())
    }

    fn serialize_none(self) -> Result<(), Error> {
        self.buf.push(1);
        Ok(())
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Error> {
        self.buf.push(0);
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<(), Error> {
        Err(unsupported("unit"))
    }

    fn serialize_unit_struct(self, name: &'static str) -> Result<(), Error> {
        Err(unsupported(name))
    }

    fn serialize_unit_variant(self, name: &'static str, _index: u32, _variant: &'static str) -> Result<(), Error> {
        Err(unsupported(name))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(self, _name: &'static str, value: &T) -> Result<(), Error> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        _index: u32,
        _variant: &'static str,
        _value: &T,
    ) -> Result<(), Error> {
        Err(unsupported(name))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<&'a mut RowWriter, Error> {
        self.write_seq_len(len)?;
        Ok(self)
    }

    fn serialize_tuple(self, _len: usize) -> Result<&'a mut RowWriter, Error> {
        Ok(self)
    }

    fn serialize_tuple_struct(self, name: &'static str, _len: usize) -> Result<Self::SerializeTupleStruct, Error> {
        Err(unsupported(name))
    }

    fn serialize_tuple_variant(
        self,
        name: &'static str,
        _index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleVariant, Error> {
        Err(unsupported(name))
    }

    fn serialize_map(self, len: Option<usize>) -> Result<&'a mut RowWriter, Error> {
        self.write_seq_len(len)?;
        Ok(self)
    }

    fn serialize_struct(self, name: &'static str, _len: usize) -> Result<&'a mut RowWriter, Error> {
        if self.in_row {
            return Err(unsupported(name));
        }
        self.in_row = true;
        Ok(self)
    }

    fn serialize_struct_variant(
        self,
        name: &'static str,
        _index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, Error> {
        Err(unsupported(name))
    }

    fn is_human_readable(&self) -> bool {
        false
    }
}

impl SerializeStruct for &mut RowWriter {
    type Ok = ();
    type Error = Error;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result<(), Error> {
        if self.rows == 0 {
            self.columns.push(key);
        }
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), Error> {
        self.in_row = false;
        Ok(())
    }

    // every row must write every column
    fn skip_field(&mut self, key: &'static str) -> Result<(), Error> {
        Err(Error::custom(format!("field must not be skipped, field={key}")))
    }
}

impl SerializeSeq for &mut RowWriter {
    type Ok = ();
    type Error = Error;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), Error> {
        Ok(())
    }
}

impl SerializeTuple for &mut RowWriter {
    type Ok = ();
    type Error = Error;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), Error> {
        Ok(())
    }
}

impl SerializeMap for &mut RowWriter {
    type Ok = ();
    type Error = Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Error> {
        key.serialize(&mut **self)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(&mut **self)
    }

    fn end(self) -> Result<(), Error> {
        Ok(())
    }
}

fn unsupported(name: &str) -> Error {
    Error::custom(format!("type is not supported in a row, type={name}"))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::Read as _;

    use lz4_flex::frame::FrameDecoder;
    use serde::Serialize;

    use super::RowWriter;

    #[derive(Serialize)]
    struct Entity<'a> {
        id: &'a str,
        #[serde(rename = "type")]
        kind: i8,
        ref_id: Option<&'a str>,
        stats: HashMap<&'a str, u16>,
    }

    #[test]
    fn write() {
        let mut writer = RowWriter::new();
        writer.write(&Entity { id: "a", kind: -1, ref_id: None, stats: HashMap::from([("k", 258)]) }).unwrap();
        writer.write(&Entity { id: "", kind: 1, ref_id: Some("b"), stats: HashMap::new() }).unwrap();
        let rows = writer.finish().unwrap();

        assert_eq!(rows.columns, ["id", "type", "ref_id", "stats"]);
        let mut data = vec![];
        FrameDecoder::new(rows.lz4.as_slice()).read_to_end(&mut data).unwrap();
        assert_eq!(data, b"\x01a\xff\x01\x01\x01k\x02\x01\x00\x01\x00\x01b\x00");
        assert_eq!(rows.bytes, data.len());
    }

    #[test]
    fn write_len() {
        for (len, expected) in [(0, vec![0]), (127, vec![0x7f]), (128, vec![0x80, 1]), (0x4000, vec![0x80, 0x80, 1])] {
            let mut writer = RowWriter::new();
            writer.write_len(len);
            assert_eq!(writer.buf, expected);
        }
    }

    #[test]
    fn reject_unsupported_row() {
        #[derive(Serialize)]
        struct Nested<'a> {
            entity: Entity<'a>,
        }

        #[derive(Serialize)]
        struct Skipped {
            id: i32,
            #[serde(skip_serializing_if = "Option::is_none")]
            ref_id: Option<i32>,
        }

        let entity = Entity { id: "", kind: 1, ref_id: None, stats: HashMap::new() };
        let error = RowWriter::new().write(&Nested { entity }).unwrap_err();
        assert_eq!(error.message, "type is not supported in a row, type=Entity");

        let error = RowWriter::new().write(&Skipped { id: 1, ref_id: None }).unwrap_err();
        assert_eq!(error.message, "field must not be skipped, field=ref_id");

        let error = RowWriter::new().write(&(1.5,)).unwrap_err();
        assert_eq!(error.message, "number type is not supported in a row, use i32, i64, u64 or Decimal64");

        let error = RowWriter::new().write(&(1, 2)).unwrap_err();
        assert_eq!(error.message, "row must be a struct");
    }
}
