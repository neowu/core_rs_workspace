use std::time::Instant;

use crate::log::inflight::with_current;

#[must_use = "the span ends when it is dropped"]
pub struct Span {
    name: &'static str,
    start_time: Instant,
    elapsed_key: &'static str,
    count_key: &'static str,
    /// Byte offset of the end of the span line, None when the span was not opened: outside an action,
    /// or nested in a log call.
    log_offset: Option<usize>,
}

#[macro_export]
macro_rules! span {
    // a span name becomes a stats key, so it must be a literal: concat! builds both keys with no allocation
    ($name:literal) => {
        $crate::log::__span(
            $name,
            concat!($name, "_elapsed"),
            concat!($name, "_count"),
            concat!(module_path!(), ":", line!()),
        )
    };
}

#[doc(hidden)]
#[inline]
pub fn __span(name: &'static str, elapsed_key: &'static str, count_key: &'static str, location: &'static str) -> Span {
    let mut log_offset = None;
    let _result = with_current(|action| {
        action.log(None, None, Some(location), format_args!("[span:{name}] >"));
        log_offset = Some(action.logs.len() - 1); // the last char of logs is always be '\n', truncate to this point
    });
    Span { name, start_time: Instant::now(), elapsed_key, count_key, log_offset }
}

impl Span {
    /// Rolls the trace back to the start of the span, so a long loop cannot fill the action buffer.
    // lint: expect(unused_pub) api for other workspaces
    pub fn clear(&self) {
        let _result = with_current(|action| {
            if let Some(offset) = self.log_offset {
                action.truncate_logs(offset);
            }
        });
    }
}

impl Drop for Span {
    fn drop(&mut self) {
        // never opened, so it does not close: no end line or stats without the start line
        if self.log_offset.is_none() {
            return;
        }
        let _result = with_current(|action| {
            let name = self.name;
            let span_elapsed = self.start_time.elapsed();

            action.log(None, None, None, format_args!("[span:{name}] elapsed={span_elapsed:?} <"));

            action.add_stat(self.elapsed_key, span_elapsed.as_nanos() as u64);
            action.add_stat(self.count_key, 1);
        });
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use crate::log::action::Action;
    use crate::log::id_generator::next_id;
    use crate::log::inflight::ActionCell;
    use crate::time::DateTime;

    fn with_action<F: FnOnce()>(task: F) -> Action {
        let cell = pin!(ActionCell::new(Action::new(next_id(0), "test", None, DateTime::now())));
        cell.as_ref().poll(task);
        cell.as_ref().finish()
    }

    #[test]
    fn span_accumulates_stats_under_compile_time_keys() {
        let action = with_action(|| {
            let _span1 = span!("db");
            let _span2 = span!("db");
        });

        assert_eq!(action.stats.iter().find(|(key, _)| *key == "db_count").map(|(_, value)| *value), Some(2));
        assert!(action.stats.iter().any(|(key, _)| *key == "db_elapsed"));
    }

    #[test]
    fn span_not_opened_in_an_action_does_not_close_in_one() {
        let span = span!("outside");
        let action = with_action(|| drop(span));

        assert!(!action.logs.contains("[span:outside]"), "logs={}", action.logs);
        assert!(action.stats.iter().all(|(key, _)| !key.starts_with("outside_")));
    }

    #[test]
    fn clear() {
        let action = with_action(|| {
            let span = span!("long");
            for i in 0..10 {
                span.clear();
                crate::log!("message, i={i}");
            }
        });

        assert!(action.logs.contains("[span:long] > ...(truncated)\n"));
        assert!(!action.logs.contains("message, i=5"));
        assert!(action.logs.contains("message, i=9"));
    }
}
