use std::borrow::Cow;
use std::fmt;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::ops::Sub;
use std::str::from_utf8;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use serde::de;
use serde::ser;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::exception;
use crate::exception::Exception;
use crate::time::date::Date;
use crate::time::duration::SignedDuration;
use crate::time::offset::Offset;
use crate::time::time::Time;

/// Timestamp in UTC, the type every app should use to store and transfer a point in time.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateTime(OffsetDateTime);

impl DateTime {
    #[inline]
    pub fn now() -> DateTime {
        DateTime(OffsetDateTime::now_utc())
    }

    #[inline]
    pub const fn new(date: Date, time: Time) -> DateTime {
        DateTime(OffsetDateTime::new_utc(date.0, time.0))
    }

    // lint: expect(unused_pub) api for other workspaces
    pub fn parse(value: &str) -> Result<DateTime, Exception> {
        OffsetDateTime::parse(value, &Rfc3339)
            .map(DateTime)
            .map_err(|err| exception!(source = err, "failed to parse date, value={value}"))
    }

    pub fn from_unix_timestamp_nanos(nanos: i128) -> Result<DateTime, Exception> {
        OffsetDateTime::from_unix_timestamp_nanos(nanos)
            .map(DateTime)
            .map_err(|err| exception!(source = err, "timestamp is out of range, nanos={nanos}"))
    }

    #[inline]
    pub fn unix_timestamp_millis(&self) -> i64 {
        let millis = self.0.unix_timestamp_nanos() / 1_000_000;
        i64::try_from(millis).expect("value must be in range")
    }

    #[inline]
    // lint: expect(unused_pub) api for other workspaces
    pub const fn timezone(self) -> Offset {
        Offset(self.0.offset())
    }

    #[inline]
    pub const fn date(self) -> Date {
        Date(self.0.date())
    }

    #[inline]
    // lint: expect(unused_pub) api for other workspaces
    pub const fn time(self) -> Time {
        Time(self.0.time())
    }

    #[inline]
    #[must_use]
    // lint: expect(unused_pub) api for other workspaces
    pub const fn with_timezone(self, offset: Offset) -> DateTime {
        DateTime(self.0.to_offset(offset.0))
    }

    #[inline]
    #[must_use]
    // lint: expect(unused_pub) api for other workspaces
    pub const fn with_date(self, date: Date) -> DateTime {
        DateTime(self.0.replace_date(date.0))
    }

    #[inline]
    #[must_use]
    // lint: expect(unused_pub) api for other workspaces
    pub const fn with_time(self, time: Time) -> DateTime {
        DateTime(self.0.replace_time(time.0))
    }

    pub fn add_duration(self, duration: SignedDuration) -> Result<DateTime, Exception> {
        self.0.checked_add(duration.0).map(DateTime).ok_or_else(|| exception!("result is out of range"))
    }

    pub fn to_rfc3339(&self) -> String {
        self.0.format(&Rfc3339).expect("format cannot fail")
    }

    /// Appends the rfc3339 form, without the temporary `String` `to_rfc3339` allocates.
    pub(crate) fn write_rfc3339(&self, out: &mut String) {
        const CAPACITY: usize = 48; // rfc3339 with nanos and offset needs 35

        let mut buf = [0_u8; CAPACITY];
        let mut cursor = buf.as_mut_slice();
        self.0.format_into(&mut cursor, &Rfc3339).expect("format cannot fail");
        // the count format_into returns leaves out the subsecond digits, so the written length is
        // taken from what the cursor consumed instead
        let written = CAPACITY - cursor.len();
        let text = buf.get(..written).and_then(|bytes| from_utf8(bytes).ok()).expect("rfc3339 is ascii");
        out.push_str(text);
    }
}

impl Debug for DateTime {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_rfc3339())
    }
}

impl Sub for DateTime {
    type Output = SignedDuration;

    #[inline]
    fn sub(self, other: DateTime) -> Self::Output {
        SignedDuration(self.0 - other.0)
    }
}

// RFC3339 in json, i64 millis in a binary format, which is a DateTime64(3) column of clickhouse,
// see spec/clickhouse.md
impl Serialize for DateTime {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            let string = self.0.to_utc().format(&Rfc3339).map_err(ser::Error::custom)?;
            serializer.serialize_str(&string)
        } else {
            serializer.serialize_i64(self.unix_timestamp_millis())
        }
    }
}

impl<'de> Deserialize<'de> for DateTime {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<DateTime, D::Error> {
        if deserializer.is_human_readable() {
            let value = Cow::<str>::deserialize(deserializer)?;
            DateTime::parse(&value).map_err(de::Error::custom)
        } else {
            let millis = i64::deserialize(deserializer)? as i128;
            DateTime::from_unix_timestamp_nanos(millis * 1_000_000).map_err(de::Error::custom)
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::json;
    use crate::time::Date;
    use crate::time::DateTime;
    use crate::time::Offset;
    use crate::time::Time;

    #[test]
    fn parse() {
        let date = DateTime::parse("2023-11-14T22:13:20.123456789Z").unwrap();
        assert_eq!(date.date(), Date::new(2023, 11, 14));
        assert_eq!(date.time(), Time::parse("22:13:20.123456789").unwrap());
        assert_eq!(date.to_rfc3339(), "2023-11-14T22:13:20.123456789Z");

        let offset = Offset::new(8, 0);
        let offset_date = date.with_timezone(offset);
        assert_eq!(offset_date, date);
        assert_eq!(offset_date.to_rfc3339(), "2023-11-15T06:13:20.123456789+08:00");
        assert_eq!(DateTime::parse("2023-11-15T06:13:20.123456789+08:00").unwrap(), date);
    }

    #[test]
    fn to_json() {
        let date = DateTime::parse("2023-11-14T22:13:20Z").unwrap();
        let json = json::to_json(&date).unwrap();
        assert_eq!(json, r#""2023-11-14T22:13:20Z""#);
        assert_eq!(json::from_json::<DateTime>(&json).unwrap(), date);
        assert_eq!(json::from_json::<DateTime>(r#""2023-11-15T06:13:20+08:00""#).unwrap(), date);

        let date = date.with_timezone(Offset::new(8, 0));
        assert_eq!(json::to_json(&date).unwrap(), r#""2023-11-14T22:13:20Z""#, "to_json should always convert to UTC");
    }

    #[test]
    fn from_unix_timestamp() {
        const EPOCH_SECONDS: i128 = 1_700_000_000; // 2023-11-14T22:13:20Z

        let date = DateTime::from_unix_timestamp_nanos(EPOCH_SECONDS * 1_000_000_000 + 123_000_000).unwrap();
        assert_eq!(date.to_rfc3339(), "2023-11-14T22:13:20.123Z");
        assert_eq!(date.unix_timestamp_millis(), 1_700_000_000_123);

        assert_eq!(
            DateTime::from_unix_timestamp_nanos(EPOCH_SECONDS * 1_000_000_000 + 123_456_789).unwrap().to_rfc3339(),
            "2023-11-14T22:13:20.123456789Z"
        );

        assert_eq!(DateTime::from_unix_timestamp_nanos(0).unwrap(), DateTime::parse("1970-01-01T00:00:00Z").unwrap());
        assert_eq!(
            DateTime::from_unix_timestamp_nanos(-500_000_000).unwrap(),
            DateTime::parse("1969-12-31T23:59:59.5Z").unwrap()
        );

        let _err = DateTime::from_unix_timestamp_nanos(i128::MAX).unwrap_err();
    }

    #[test]
    fn sub() {
        let date1 = DateTime::parse("2023-11-14T22:13:20Z").unwrap();
        let date2 = DateTime::parse("2023-11-14T22:13:21.500Z").unwrap();
        assert_eq!((date2 - date1).as_millis(), 1500);
        assert_eq!((date1 - date2).as_millis(), -1500);
        assert_eq!((date2 - date1).as_secs(), 1);
    }

    #[test]
    fn write_rfc3339_matches_to_rfc3339() {
        let date = DateTime::parse("2023-11-14T22:13:20.123456789Z").unwrap();
        let cases = [date, date.with_timezone(Offset::new(8, 0)), DateTime::parse("2023-11-14T22:13:20Z").unwrap()];

        for case in cases {
            let mut out = String::from("date=");
            case.write_rfc3339(&mut out);
            assert_eq!(out, format!("date={}", case.to_rfc3339()));
        }
    }
}
