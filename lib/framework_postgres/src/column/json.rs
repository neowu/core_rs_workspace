use std::fmt::Debug;

use framework::exception::Exception;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::oid;
use super::reader::ReadColumn;
use super::writer::WriteColumn;
use super::writer::write_sized;

// the version of the binary format of jsonb, which is the json text after it
const JSONB_VERSION: u8 = 1;

/// The value of a `jsonb` or `json` column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Json<T>(pub T);

impl<T: Serialize + Debug + Send + Sync> WriteColumn for Json<T> {
    const OID: u32 = oid::JSONB;
    const ARRAY_OID: u32 = oid::JSONB_ARRAY;

    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        write_sized(buf, |buf| {
            buf.push(JSONB_VERSION);
            Ok(serde_json::to_writer(buf, &self.0)?)
        })
    }
}

impl<T: DeserializeOwned> ReadColumn for Json<T> {
    fn match_type(oid: u32) -> bool {
        matches!(oid, oid::JSONB | oid::JSON)
    }

    fn read_column(value: &[u8]) -> Result<Json<T>, Exception> {
        // json has no version, and can't start with this byte
        let json = value.strip_prefix(&[JSONB_VERSION]).unwrap_or(value);
        Ok(Json(serde_json::from_slice(json)?))
    }
}

#[cfg(test)]
mod tests {
    use super::Json;
    use super::ReadColumn as _;
    use super::WriteColumn as _;

    #[test]
    fn write() {
        let mut buf = vec![];
        Json(vec!["a"]).write_column(&mut buf).unwrap();
        assert_eq!(buf, b"\0\0\0\x06\x01[\"a\"]");
    }

    #[test]
    fn read() {
        let value = Json(vec!["a".to_owned()]);
        assert_eq!(Json::read_column(b"\x01[\"a\"]").unwrap(), value);
        assert_eq!(Json::read_column(b" [\"a\"]").unwrap(), value);
        <Json<Vec<String>>>::read_column(b"\x01{}").unwrap_err();
    }
}
