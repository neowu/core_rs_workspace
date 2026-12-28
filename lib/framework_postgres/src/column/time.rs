use framework::exception;
use framework::exception::Exception;
use framework::time::Date;
use framework::time::DateTime;
use framework::time::SignedDuration;
use framework::time::Time;

use super::oid;
use super::reader::ReadColumn;
use super::reader::read_array;
use super::writer::WriteColumn;
use super::writer::write_bytes;

// a date is i32 days and a timestamptz i64 microseconds since this epoch
const EPOCH: Date = Date::new(2000, 1, 1);
const EPOCH_TIME: DateTime = DateTime::new(EPOCH, Time::MIDNIGHT);

impl WriteColumn for Date {
    const OID: u32 = oid::DATE;
    const ARRAY_OID: u32 = oid::DATE_ARRAY;

    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        let days = i32::try_from(*self - EPOCH)?;
        write_bytes(buf, &days.to_be_bytes())
    }
}

// infinity is i32::MAX / i32::MIN, both are out of range
impl ReadColumn for Date {
    fn match_type(oid: u32) -> bool {
        oid == oid::DATE
    }

    fn read_column(value: &[u8]) -> Result<Date, Exception> {
        EPOCH.add_days(i64::from(i32::from_be_bytes(read_array(value)?)))
    }
}

impl WriteColumn for DateTime {
    const OID: u32 = oid::TIMESTAMPTZ;
    const ARRAY_OID: u32 = oid::TIMESTAMPTZ_ARRAY;

    // precision below a microsecond is truncated
    fn write_column(&self, buf: &mut Vec<u8>) -> Result<(), Exception> {
        let micros = i64::try_from((*self - EPOCH_TIME).as_nanos() / 1_000)?;
        write_bytes(buf, &micros.to_be_bytes())
    }
}

// infinity is i64::MAX / i64::MIN, both are out of range
impl ReadColumn for DateTime {
    fn match_type(oid: u32) -> bool {
        oid == oid::TIMESTAMPTZ
    }

    fn read_column(value: &[u8]) -> Result<DateTime, Exception> {
        let micros = i64::from_be_bytes(read_array(value)?);
        EPOCH_TIME
            .add_duration(SignedDuration::from_nanos(i128::from(micros) * 1_000))
            .map_err(|err| exception!(source = err, "timestamp is out of range, micros={micros}"))
    }
}

#[cfg(test)]
mod tests {
    use framework::time::Date;
    use framework::time::DateTime;

    use super::ReadColumn as _;
    use super::WriteColumn;

    fn write<T: WriteColumn>(value: &T) -> Vec<u8> {
        let mut buf = vec![];
        value.write_column(&mut buf).unwrap();
        buf.split_off(4)
    }

    #[test]
    fn date() {
        let date = Date::new(2026, 7, 15);
        assert_eq!(write(&date), 9_692_i32.to_be_bytes());
        assert_eq!(Date::read_column(&9_692_i32.to_be_bytes()).unwrap(), date);

        let before_epoch = Date::new(1970, 1, 1);
        assert_eq!(write(&before_epoch), (-10_957_i32).to_be_bytes());
        assert_eq!(Date::read_column(&(-10_957_i32).to_be_bytes()).unwrap(), before_epoch);
    }

    #[test]
    fn date_time() {
        let date_time = DateTime::parse("2026-07-15T12:30:45.123456Z").unwrap();
        assert_eq!(write(&date_time), 837_433_845_123_456_i64.to_be_bytes());
        assert_eq!(DateTime::read_column(&837_433_845_123_456_i64.to_be_bytes()).unwrap(), date_time);
    }

    #[test]
    fn date_time_truncates_nanos() {
        // truncated toward the epoch, so it rounds up before it
        let bytes = write(&DateTime::parse("1970-01-01T00:00:00.123456789Z").unwrap());
        assert_eq!(bytes, (-946_684_799_876_543_i64).to_be_bytes());
        assert_eq!(DateTime::read_column(&bytes).unwrap().to_rfc3339(), "1970-01-01T00:00:00.123457Z");
    }

    #[test]
    fn reject_infinity() {
        Date::read_column(&i32::MAX.to_be_bytes()).unwrap_err();
        let error = DateTime::read_column(&i64::MAX.to_be_bytes()).unwrap_err();
        assert!(error.message.starts_with("timestamp is out of range"));
    }
}
