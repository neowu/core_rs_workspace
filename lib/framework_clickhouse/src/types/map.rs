use serde::Serialize;
use serde::Serializer;
use serde::ser::SerializeMap as _;

// maps to a clickhouse Map(K, V) column from an ordered slice of pairs, so a row points at the message's own
// list: nothing allocated, no key hashed, order and repeated keys kept, see spec/clickhouse.md
#[derive(Debug)]
pub struct Map<'a, K, V>(pub &'a [(K, V)]);

impl<K: AsRef<str>, V: Serialize> Serialize for Map<'_, K, V> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in self.0 {
            map.serialize_entry(key.as_ref(), value)?;
        }
        map.end()
    }
}

#[cfg(test)]
mod tests {
    use framework::json;

    use super::Map;

    #[test]
    fn serialize_in_slice_order() {
        let stats = [("elapsed".to_owned(), 42_u64), ("db_count".to_owned(), 1)];
        assert_eq!(json::to_json(&Map(&stats)).unwrap(), r#"{"elapsed":42,"db_count":1}"#);
    }

    #[test]
    fn serialize_empty() {
        let stats: [(String, u64); 0] = [];
        assert_eq!(json::to_json(&Map(&stats)).unwrap(), "{}");
    }
}
