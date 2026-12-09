use std::borrow::Cow;
use std::fmt;
use std::fmt::Write as _;
use std::panic::Location;
use std::str::from_utf8;
use std::time::Duration;
use std::time::Instant;

use crate::appender::ActionMessage;
use crate::appender::CONTEXT;
use crate::exception::ErrorCode;
use crate::exception::Exception;
use crate::exception::Severity;
use crate::log::ContextValues;
use crate::log::id_generator::Id;
use crate::log::mask::mask_logs;
use crate::string::StringExt as _;
use crate::time::DateTime;
use crate::write_str;

const MAX_LOG_BYTES: usize = 512 * 1024; // soft limitation, framework may still write few lines after hits limit
const MAX_LOG_MESSAGE_LEN: usize = 10_000;
const MAX_ERROR_MESSAGE_LEN: usize = 200;
const MAX_CONTEXT_VALUE_LEN: usize = 1_000;

// lint: enforce(field_write)
pub(crate) struct Action {
    pub(crate) start_time: Instant,
    pub(crate) id: Id,
    pub(crate) kind: &'static str,
    timestamp: DateTime,
    ref_ids: Option<Vec<String>>,
    severity: Severity,
    error: Option<Error>,
    context: Vec<(Cow<'static, str>, ContextValues)>,
    pub(crate) stats: Vec<(Cow<'static, str>, u64)>,
    pub(crate) logs: String, // All log lines in one buffer, separated by '\n'
    pub(crate) trace: bool,
}

struct Error {
    code: Option<ErrorCode>,
    message: String,
}

impl Action {
    pub(crate) fn new(id: Id, kind: &'static str, ref_ids: Option<Vec<String>>, timestamp: DateTime) -> Action {
        // fits a typical http action (request headers, context and response), growing copies the whole buffer
        let mut logs = String::with_capacity(2048);
        write_str!(logs, "# [action] id={id}, kind={kind}, date=");
        timestamp.write_rfc3339(&mut logs);
        write_str!(logs, ", ref_id={ref_ids:?}\n");

        Action {
            start_time: Instant::now(),
            id,
            kind,
            timestamp,
            ref_ids,
            severity: Severity::Info,
            error: None,
            context: Vec::with_capacity(8),
            // slot 0 is reserved so elapsed always leads the stats and the vec allocates exactly once
            stats: {
                let mut stats = Vec::with_capacity(16);
                stats.push((Cow::Borrowed("elapsed"), 0));
                stats
            },
            logs,
            trace: false,
        }
    }

    const fn flush_trace(&self) -> bool {
        self.error.is_some() || self.trace
    }

    /// Rolls the logs back to `offset`, which a span took when it started.
    pub(crate) fn truncate_logs(&mut self, offset: usize) {
        // generally span is always perfect nested
        // in case a crossed span can hold a stale offset, truncating off a char boundary would panic
        if offset <= self.logs.len() && self.logs.is_char_boundary(offset) {
            self.logs.truncate(offset);
            if self.logs.ends_with('>') {
                self.logs.push_str(" ...(truncated)\n");
            }
        }
    }

    pub(crate) fn add_context(&mut self, key: &'static str, mut values: ContextValues) {
        for value in &mut values {
            truncate_with_marker(value, MAX_CONTEXT_VALUE_LEN);
        }
        self.context.push((key.into(), values));
    }

    /// Accumulates into an existing key or appends it. Keys come from stringify!/concat! and an action
    /// carries at most ~20, so a linear scan beats hashing a string on every write.
    pub(crate) fn add_stat(&mut self, key: &'static str, value: u64) {
        if let Some(entry) = self.stats.iter_mut().find(|(existing, _)| *existing == key) {
            entry.1 += value;
        } else {
            self.stats.push((Cow::Borrowed(key), value));
        }
    }

    /// The only way to append a prefixed log line, promotes the action severity when one is given.
    pub(crate) fn log(
        &mut self,
        severity: Option<Severity>,
        error_code: Option<ErrorCode>,
        location: Option<&'static str>,
        message: fmt::Arguments<'_>,
    ) {
        self.log_line(severity, error_code, location, message, MAX_LOG_BYTES, MAX_LOG_MESSAGE_LEN);

        if let Some(severity) = severity
            && severity >= Severity::Warn
        {
            self.update_error(severity, error_code, &message.to_string());
        }
    }

    pub(crate) fn log_exception(&mut self, exception: &Exception) {
        self.log_line(
            Some(exception.severity),
            exception.code,
            exception.location,
            format_args!("{}\n{}", exception.message, exception.backtrace()),
            MAX_LOG_BYTES,
            MAX_LOG_MESSAGE_LEN,
        );

        // the line carries the backtrace too, so the error message comes from the exception itself
        self.update_error(exception.severity, exception.code, &exception.message);
    }

    pub(crate) fn finish(&mut self) {
        let elapsed = self.start_time.elapsed();
        self.add_stat("elapsed", elapsed.as_nanos() as u64);
        if self.flush_trace() {
            mask_logs(&mut self.logs);
            let message = format_args!("# [action] elapsed={elapsed:?}");
            write_str!(self.logs, "{message}");
        }
    }

    fn log_line(
        &mut self,
        severity: Option<Severity>,
        error_code: Option<ErrorCode>,
        location: Option<impl LineLocation>,
        message: fmt::Arguments<'_>,
        max_log_bytes: usize,
        max_message_len: usize,
    ) {
        // errors always go in, they are what the log is read for
        let over_limit = self.logs.len() >= max_log_bytes;
        if over_limit && severity != Some(Severity::Error) {
            return;
        }

        write_elapsed(&mut self.logs, self.start_time.elapsed());
        let logs = &mut self.logs;
        if let Some(location) = location {
            location.write(logs);
            logs.push(' ');
        }
        if let Some(severity) = severity {
            logs.push_str(severity.as_str());
            logs.push(' ');
        }
        if let Some(error_code) = error_code {
            logs.push('[');
            logs.push_str(error_code.as_str());
            logs.push_str("] ");
        }

        // bounded while formatting, a large body is never copied in whole only to be cut
        let mut writer = BoundedWriter { out: logs, remaining: max_message_len, truncated: false };
        let _: fmt::Result = writer.write_fmt(message); // errs only once the bound is hit, formatting stops there
        if writer.truncated {
            logs.push_str("...(truncated)\n");
        } else {
            logs.push('\n');
        }

        if !over_limit && logs.len() >= max_log_bytes {
            logs.push_str("...(log limit reached)\n");
        }
    }

    fn update_error(&mut self, severity: Severity, error_code: Option<ErrorCode>, error_message: &str) {
        if self.error.is_none() || self.severity < severity {
            self.severity = severity;
            self.error = Some(Error {
                code: error_code,
                message: error_message.truncate_to_max(MAX_ERROR_MESSAGE_LEN).to_owned(),
            });
        }
    }
}

/// Truncates in place on a char boundary, appending the marker only when something was cut.
// a log macro passes a ready string, an exception the location it captured
trait LineLocation {
    fn write(self, logs: &mut String);
}

impl LineLocation for &'static str {
    fn write(self, logs: &mut String) {
        logs.push_str(self);
    }
}

impl LineLocation for &'static Location<'static> {
    fn write(self, logs: &mut String) {
        write_str!(logs, "{self}");
    }
}

fn truncate_with_marker(value: &mut String, len: usize) {
    if value.len() <= len {
        return;
    }

    let new_len = value.truncate_to_max(len).len();
    value.truncate(new_len);
    value.push_str("...(truncated)");
}

struct BoundedWriter<'a> {
    out: &'a mut String,
    remaining: usize,
    truncated: bool,
}

impl fmt::Write for BoundedWriter<'_> {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        if value.len() <= self.remaining {
            self.out.push_str(value);
            self.remaining -= value.len();
            return Ok(());
        }
        self.out.push_str(value.truncate_to_max(self.remaining));
        self.remaining = 0; // nothing after the cut, even if a Display impl ignores the error
        self.truncated = true;
        Err(fmt::Error)
    }
}

/// Appends the `MM:SS.NNNNNNNNN ` prefix every log line carries. Hand rolled because at this call
/// rate core::fmt's padding path is a measurable share of the profile.
fn write_elapsed(out: &mut String, elapsed: Duration) {
    let total_seconds = elapsed.as_secs();
    let minutes = total_seconds / 60;
    let seconds = total_seconds % 60;
    let nanos = elapsed.subsec_nanos();

    if minutes > 99 {
        crate::write_str!(out, "{minutes:02}:{seconds:02}.{nanos:09} ");
        return;
    }

    let mut buf = [b' '; 16]; // MM:SS.NNNNNNNNN and the trailing space
    write_digits(&mut buf[0..2], minutes as u32);
    buf[2] = b':';
    write_digits(&mut buf[3..5], seconds as u32);
    buf[5] = b'.';
    write_digits(&mut buf[6..15], nanos);
    out.push_str(from_utf8(&buf).expect("digits are ascii"));
}

fn write_digits(out: &mut [u8], mut value: u32) {
    for slot in out.iter_mut().rev() {
        *slot = b'0' + (value % 10) as u8;
        value /= 10;
    }
}

impl From<Action> for ActionMessage {
    fn from(action: Action) -> ActionMessage {
        let context = CONTEXT.get().expect("context must be initialized");

        // the buffer already carries the lines joined by '\n', so this is a move
        let logs = action.flush_trace().then_some(action.logs);

        let (error_code, error_message) = match action.error {
            Some(error) => (error.code.map(|code| code.as_str().to_owned()), Some(error.message)),
            None => (None, None),
        };

        ActionMessage {
            id: action.id.as_str().to_owned(),
            timestamp: action.timestamp,
            app: Cow::Borrowed(context.app),
            host: Cow::Borrowed(&context.host),
            kind: Cow::Borrowed(action.kind),
            severity: action.severity,
            ref_ids: action.ref_ids,
            error_code,
            error_message,
            context: action.context,
            stats: action.stats,
            logs,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::time::Duration;

    use smallvec::smallvec;

    use super::Action;
    use super::MAX_LOG_BYTES;
    use crate::appender::ActionMessage;
    use crate::appender::CONTEXT;
    use crate::appender::Context;
    use crate::exception::ErrorCode;
    use crate::exception::Severity;
    use crate::log::ScalarContextValue as _;
    use crate::log::id_generator::next_id;
    use crate::time::DateTime;

    fn action() -> Action {
        Action::new(next_id(0), "test", None, DateTime::now())
    }

    #[test]
    fn add_context_truncates_values_and_preserves_entries() {
        let mut action = action();
        let logs = action.logs.clone();
        action.add_context("scalar", smallvec!["老".repeat(334)]);
        action.add_context("empty", smallvec![]);
        action.add_context("single", smallvec!["one".to_owned()]);
        action.add_context("multiple", smallvec!["x".repeat(1_001), "老".repeat(334)]);
        action.add_context("scalar", smallvec!["x".repeat(1_000)]);

        assert_eq!(
            action.context,
            vec![
                (Cow::Borrowed("scalar"), smallvec![format!("{}...(truncated)", "老".repeat(333))]),
                (Cow::Borrowed("empty"), smallvec![]),
                (Cow::Borrowed("single"), smallvec!["one".to_owned()]),
                (
                    Cow::Borrowed("multiple"),
                    smallvec![
                        format!("{}...(truncated)", "x".repeat(1_000)),
                        format!("{}...(truncated)", "老".repeat(333))
                    ]
                ),
                (Cow::Borrowed("scalar"), smallvec!["x".repeat(1_000)]),
            ]
        );
        assert_eq!(action.logs, logs);
    }

    #[test]
    fn truncate_with_marker() {
        let mut cut_at_char = "123老虎456".to_owned();
        super::truncate_with_marker(&mut cut_at_char, 6);
        assert_eq!(cut_at_char, "123老...(truncated)");

        let mut cut_mid_char = "123老虎456".to_owned();
        super::truncate_with_marker(&mut cut_mid_char, 10);
        assert_eq!(cut_mid_char, "123老虎4...(truncated)");

        // nothing was cut, so no marker
        let mut untouched = "123".to_owned();
        super::truncate_with_marker(&mut untouched, 3);
        assert_eq!(untouched, "123");
    }

    #[test]
    fn log_line_truncates_message() {
        let mut action = action();
        // 3 bytes per char, so the 100 byte cap lands mid char and walks back to 99
        action.log_line(None, None, Some("location"), format_args!("{}", "老".repeat(10)), MAX_LOG_BYTES, 10);
        assert!(action.logs.ends_with("...(truncated)\n"));
        let message = action.logs.rsplit("location ").next().expect("message must be present");
        assert_eq!(message.len(), 9 + "...(truncated)\n".len());
    }

    #[test]
    fn log_line_formats_large_message_bounded() {
        let mut action = action();
        let capacity = action.logs.capacity();
        let body = "x".repeat(1024 * 1024);
        action.log_line(None, None, Some("location"), format_args!("body={body}"), MAX_LOG_BYTES, 100);
        assert!(action.logs.ends_with(&format!("location body={}...(truncated)\n", "x".repeat(95))));
        assert_eq!(action.logs.capacity(), capacity); // the body was never copied into the buffer
    }

    #[test]
    fn log_line_keeps_message_of_exactly_max_len() {
        let mut action = action();
        action.log_line(None, None, Some("location"), format_args!("{}", "x".repeat(10)), MAX_LOG_BYTES, 10);
        assert!(action.logs.ends_with(&format!("location {}\n", "x".repeat(10))));
    }

    #[test]
    fn log_line_stops_at_max_log_bytes() {
        let mut action = action();
        let max_log_bytes = action.logs.len() + 1; // the next line overshoots the limit

        action.log_line(None, None, Some("location"), format_args!("first"), max_log_bytes, 100);
        assert!(action.logs.contains("location first\n"));
        assert!(action.logs.ends_with("...(log limit reached)\n"));

        let logs = action.logs.clone();
        action.log_line(None, None, Some("location"), format_args!("second"), max_log_bytes, 100);
        assert_eq!(action.logs, logs); // dropped, the limit was already reached
    }

    #[test]
    fn log_line_always_logs_error_over_max_log_bytes() {
        let mut action = action();
        let max_log_bytes = action.logs.len() + 1; // the next line overshoots the limit

        action.log_line(None, None, Some("loc"), format_args!("first"), max_log_bytes, 100);
        assert!(action.logs.ends_with("...(log limit reached)\n"));

        action.log_line(Some(Severity::Error), None, Some("loc1"), format_args!("error_message"), max_log_bytes, 100);
        assert!(action.logs.ends_with("loc1 ERROR error_message\n")); // no second limit marker

        action.log_line(Some(Severity::Warn), None, Some("loc2"), format_args!("warn"), max_log_bytes, 100);
        assert!(action.logs.ends_with("loc1 ERROR error_message\n")); // still dropped
    }

    #[test]
    fn log_error() {
        let mut action = action();
        action.log(Some(Severity::Error), Some(ErrorCode::new("CODE")), Some("location"), format_args!("boom"));

        assert_eq!(action.severity, Severity::Error);
        let error = action.error.as_ref().expect("error must be set");
        assert_eq!(error.code, Some(ErrorCode::new("CODE")));
        assert_eq!(error.message, "boom");
        assert!(action.logs.ends_with("location ERROR [CODE] boom\n"));
    }

    #[test]
    fn finish_masks_flushed_trace() {
        let mut action = action();
        action.log(None, None, Some("location"), format_args!(r#"body={{"password":"secret"}}"#));
        action.trace = true;
        action.finish();
        assert!(action.logs.contains("location body={\"password\":\"**masked**\"}\n"));
    }

    #[test]
    fn update_error_keeps_the_highest_severity() {
        let mut action = action();
        action.log(Some(Severity::Error), Some(ErrorCode::new("FIRST")), Some("location"), format_args!("first"));
        action.log(Some(Severity::Warn), Some(ErrorCode::new("SECOND")), Some("location"), format_args!("second"));

        assert_eq!(action.severity, Severity::Error);
        assert_eq!(action.error.as_ref().and_then(|error| error.code), Some(ErrorCode::new("FIRST")));
    }

    #[test]
    fn write_elapsed_matches_the_format() {
        let cases = [
            Duration::ZERO,
            Duration::from_nanos(1),
            Duration::new(9, 87_654_321),
            Duration::new(59, 999_999_999),
            Duration::new(605, 100_000_000),
            Duration::new(6000, 0), // 100 minutes, past the two digit fast path
        ];

        for elapsed in cases {
            let (minutes, seconds, nanos) = (elapsed.as_secs() / 60, elapsed.as_secs() % 60, elapsed.subsec_nanos());
            let mut out = String::new();
            super::write_elapsed(&mut out, elapsed);
            assert_eq!(out, format!("{minutes:02}:{seconds:02}.{nanos:09} "));
        }
    }

    #[test]
    fn action_message_preserves_storage_and_wire_format() {
        let context = CONTEXT.get_or_init(|| Context { app: "test", host: "host".to_owned() });
        let id = next_id(0);
        let mut action = Action::new(id, "http", None, DateTime::now());
        action.context.push((Cow::Borrowed("method"), "GET".__into_context_value()));
        action.add_stat("count", 2);
        let context_buffer = action.context.as_ptr();
        let stats_buffer = action.stats.as_ptr();

        let message = ActionMessage::from(action);
        assert_eq!(message.context.as_ptr(), context_buffer);
        assert_eq!(message.stats.as_ptr(), stats_buffer);
        assert!(matches!(message.app, Cow::Borrowed(_)));
        assert!(matches!(message.host, Cow::Borrowed(_)));
        assert!(matches!(message.kind, Cow::Borrowed(_)));
        assert!(message.context.iter().all(|(key, values)| matches!(key, Cow::Borrowed(_)) && !values.spilled()));
        assert!(message.stats.iter().all(|(key, _)| matches!(key, Cow::Borrowed(_))));

        let encoded = serde_json::to_value(&message).unwrap();
        assert_eq!(
            encoded,
            serde_json::json!({
                "id": id.as_str(), "timestamp": message.timestamp, "app": context.app,
                "host": context.host, "kind": "http", "severity": "INFO",
                "context": [["method", ["GET"]]], "stats": [["elapsed", 0], ["count", 2]]
            })
        );
        let decoded: ActionMessage = serde_json::from_value(encoded.clone()).unwrap();
        assert!(matches!(decoded.app, Cow::Owned(_)));
        assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
    }
}
