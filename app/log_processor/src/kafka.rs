use std::collections::HashMap;

use framework::exception::Exception;
use framework_clickhouse::ColumnWriter;
use framework_clickhouse::WriteColumn;
use framework_clickhouse::types::Decimal64;
use framework_macro::Enum8;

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

// a clickhouse Map column is not nullable, so a map java core-ng left out is written as empty
struct OptionMap<'a, V>(Option<&'a HashMap<String, V>>);

impl<V: WriteColumn> WriteColumn for OptionMap<'_, V> {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_map(|map| {
            for (key, value) in self.0.into_iter().flatten() {
                map.entry(key, value)?;
            }
            Ok(())
        })
    }
}

// java core-ng sends stats as f64 and the column is Decimal64(3), so values are converted as written.
// `elapsed` leads the map: clickhouse resolves a repeated key to the first entry, see spec/clickhouse.md
struct Stats<'a> {
    elapsed: Option<i64>,
    stats: Option<&'a HashMap<String, f64>>,
}

impl WriteColumn for Stats<'_> {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_map(|map| {
            if let Some(elapsed) = self.elapsed {
                map.entry("elapsed", &Decimal64::<3>::from(elapsed as f64))?;
            }
            for (key, value) in self.stats.into_iter().flatten() {
                map.entry(key, &Decimal64::<3>::from(*value))?;
            }
            Ok(())
        })
    }
}
