use std::collections::HashMap;

use framework_clickhouse::types::Decimal64;
use framework_macro::Enum8;
use serde::Serialize;
use serde::Serializer;
use serde::ser::SerializeMap as _;

pub(crate) mod action_log_handler;
pub(crate) mod event_handler;
pub(crate) mod stat_handler;

// Enum8('OK' = 1, 'WARN' = 2, 'ERROR' = 3), the result column of the action, event and stat tables
#[derive(Enum8)]
enum LogResult {
    Ok = 1,
    Warn = 2,
    Error = 3,
}

impl LogResult {
    fn parse(result: &str) -> LogResult {
        match result {
            "WARN" => LogResult::Warn,
            "ERROR" => LogResult::Error,
            _ => LogResult::Ok,
        }
    }
}

// a clickhouse Map column is not nullable, so a map java core-ng left out serializes as empty
struct OptionMap<'a, V>(Option<&'a HashMap<String, V>>);

impl<V: Serialize> Serialize for OptionMap<'_, V> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.map_or(0, HashMap::len)))?;
        for (key, value) in self.0.into_iter().flatten() {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

// java core-ng sends stats as f64 and the column is Decimal64(3), so values are converted as written.
// `elapsed` leads the map: clickhouse resolves a repeated key to the first entry, see spec/clickhouse.md
struct Stats<'a> {
    elapsed: Option<i64>,
    stats: Option<&'a HashMap<String, f64>>,
}

impl Serialize for Stats<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let entries = usize::from(self.elapsed.is_some()) + self.stats.map_or(0, HashMap::len);
        let mut map = serializer.serialize_map(Some(entries))?;
        if let Some(elapsed) = self.elapsed {
            map.serialize_entry("elapsed", &Decimal64::<3>::from(elapsed as f64))?;
        }
        for (key, value) in self.stats.into_iter().flatten() {
            map.serialize_entry(key, &Decimal64::<3>::from(*value))?;
        }
        map.end()
    }
}
