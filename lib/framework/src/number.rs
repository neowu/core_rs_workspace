use crate::exception;
use crate::exception::Exception;

#[inline]
// lint: expect(unused_pub) api for other workspaces
pub fn parse_i32(value: &str) -> Result<i32, Exception> {
    value.parse::<i32>().map_err(|err| exception!(source = err, "failed to parse, value={value}"))
}

#[inline]
// lint: expect(unused_pub) api for other workspaces
pub fn parse_i64(value: &str) -> Result<i64, Exception> {
    value.parse::<i64>().map_err(|err| exception!(source = err, "failed to parse, value={value}"))
}

#[inline]
// lint: expect(unused_pub) api for other workspaces
pub fn parse_u64(value: &str) -> Result<u64, Exception> {
    value.parse::<u64>().map_err(|err| exception!(source = err, "failed to parse, value={value}"))
}

#[cfg(test)]
mod tests {
    use super::parse_i32;
    use super::parse_i64;
    use super::parse_u64;

    // text input such as path params, headers and env vars, failure is an Exception carrying the value
    #[test]
    fn parse() {
        assert_eq!(parse_i32("-5").unwrap(), -5);
        assert_eq!(parse_i64("1700000000123").unwrap(), 1_700_000_000_123);
        assert_eq!(parse_u64("18446744073709551615").unwrap(), u64::MAX);
    }

    #[test]
    fn parse_invalid() {
        let _err = parse_i32("2147483648").unwrap_err(); // out of range
        let _err = parse_i64("1.5").unwrap_err();
        let _err = parse_i64(" 1").unwrap_err(); // not trimmed
        let _err = parse_u64("-1").unwrap_err();
        let _err = parse_u64("").unwrap_err();
        let _err = parse_u64("invalid").unwrap_err();
    }
}
