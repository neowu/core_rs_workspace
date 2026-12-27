use std::error::Error;
use std::fmt;
use std::fmt::Display;
use std::fmt::Formatter;

use serde::Deserializer;
use serde::de;
use serde::de::DeserializeOwned;
use serde::de::Visitor;
use serde::forward_to_deserialize_any;

// what a row deserializes from, asked from serde rather than from a derive of our own
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowType {
    // a struct, matched with the columns by name
    Struct(&'static [&'static str]),
    // a tuple, matched by position
    Tuple(usize),
    // anything else is the value of the only column
    Value,
}

impl RowType {
    pub(crate) fn of<T: DeserializeOwned>() -> RowType {
        T::deserialize(Probe).map_or_else(|Probed(row_type)| row_type, |_| RowType::Value)
    }
}

struct Probe;

// the probe stops at the first call of the row type, and carries what it asked for as the error
#[derive(Debug)]
struct Probed(RowType);

impl Display for Probed {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("row type")
    }
}

impl Error for Probed {}

impl de::Error for Probed {
    fn custom<T: Display>(_message: T) -> Probed {
        Probed(RowType::Value)
    }
}

impl<'de> Deserializer<'de> for Probe {
    type Error = Probed;

    fn deserialize_any<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, Probed> {
        Err(Probed(RowType::Value))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, Probed> {
        Err(Probed(RowType::Struct(fields)))
    }

    fn deserialize_tuple<V: Visitor<'de>>(self, len: usize, _visitor: V) -> Result<V::Value, Probed> {
        Err(Probed(RowType::Tuple(len)))
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(self, _name: &'static str, visitor: V) -> Result<V::Value, Probed> {
        visitor.visit_newtype_struct(self)
    }

    fn is_human_readable(&self) -> bool {
        false
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf option unit unit_struct
        seq tuple_struct map enum identifier ignored_any
    }
}

#[cfg(test)]
mod tests {
    use framework::time::DateTime;
    use serde::Deserialize;

    use super::RowType;

    #[derive(Deserialize)]
    #[expect(dead_code, reason = "only its fields are asked for")]
    struct Entity {
        id: String,
        #[serde(rename = "type")]
        kind: i8,
    }

    #[test]
    fn row_type() {
        assert_eq!(RowType::of::<Entity>(), RowType::Struct(&["id", "type"]));
        assert_eq!(RowType::of::<(String, i64)>(), RowType::Tuple(2));
        assert_eq!(RowType::of::<String>(), RowType::Value);
        assert_eq!(RowType::of::<Option<i64>>(), RowType::Value);
        assert_eq!(RowType::of::<Vec<String>>(), RowType::Value);
        assert_eq!(RowType::of::<DateTime>(), RowType::Value);
    }
}
