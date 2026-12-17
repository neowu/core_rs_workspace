use std::fmt::Debug;

use serde::Serialize;
use serde::de::Deserialize;

use crate::exception;
use crate::exception::Exception;

pub fn from_json<'a, T>(json: &'a str) -> Result<T, Exception>
where
    T: Deserialize<'a>,
{
    serde_json::from_str(json).map_err(|err| exception!(source = err, "failed to deserialize, json={json}"))
}

pub fn to_json<T>(object: &T) -> Result<String, Exception>
where
    T: Serialize + Debug,
{
    serde_json::to_string(object).map_err(|err| exception!(source = err, "failed to serialize, object={object:?}"))
}

pub fn to_json_value<T>(enum_value: &T) -> String
where
    T: Serialize + Debug,
{
    if let Ok(value) = serde_json::to_string(enum_value) {
        value[1..value.len() - 1].to_string()
    } else {
        String::default()
    }
}

#[cfg(test)]
mod tests {
    use framework_macro::Enum8;

    use super::from_json;
    use super::to_json;

    // Enum8('OK' = 1, 'ERROR' = -2)
    #[derive(Enum8, Debug, PartialEq)]
    enum TestResult {
        Ok = 1,
        Error = -2,
    }

    // a proc macro crate cannot use its own derive, so what `#[derive(Enum8)]` generates is tested here:
    // a variant maps to its Int8 value, and a value no variant has is rejected
    #[test]
    fn enum8_serde_i8() {
        assert_eq!(to_json(&TestResult::Ok).unwrap(), "1");
        assert_eq!(to_json(&TestResult::Error).unwrap(), "-2");
        assert_eq!(from_json::<TestResult>("1").unwrap(), TestResult::Ok);
        assert_eq!(from_json::<TestResult>("-2").unwrap(), TestResult::Error);
        let error = from_json::<TestResult>("3").unwrap_err();
        assert!(error.to_string().starts_with("failed to deserialize, json=3"));
    }
}
