use std::borrow::Cow;

use framework::appender::ActionMessage;
use framework::appender::ContextValues;
use framework::exception::Exception;
use framework::time::DateTime;
use framework_clickhouse::ClickHouse;
use framework_clickhouse::ColumnWriter;
use framework_clickhouse::WriteColumn;
use framework_macro::ClickHouseRow;
use framework_nats::consumer::Message;

use crate::nats::Severity;
use crate::state::AppState;

// the row borrows from the message and its map columns are written from the message's own ordered pairs,
// so a batch is inserted without copying a string or building a HashMap per row
#[derive(ClickHouseRow)]
#[table(name = "action_rs")]
struct ActionRow<'a> {
    #[column(name = "timestamp")]
    timestamp: DateTime,
    #[column(name = "id")]
    id: &'a str,
    #[column(name = "app")]
    app: &'a str,
    #[column(name = "host")]
    host: &'a str,
    #[column(name = "severity")]
    severity: Severity,
    #[column(name = "kind")]
    kind: &'a str,
    #[column(name = "ref_id")]
    ref_id: Option<&'a str>,
    #[column(name = "ref_ids")]
    ref_ids: &'a [String],
    #[column(name = "error_code")]
    error_code: Option<&'a str>,
    #[column(name = "error_message")]
    error_message: Option<&'a str>,
    #[column(name = "context")]
    context: SingleContext<'a>,
    #[column(name = "multi_context")]
    multi_context: MultiContext<'a>,
    // ordered pairs are written the same as a map
    #[column(name = "stats")]
    stats: &'a [(Cow<'static, str>, u64)],
}

#[derive(ClickHouseRow)]
#[table(name = "trace_rs")]
struct TraceRow<'a> {
    #[column(name = "timestamp")]
    timestamp: DateTime,
    #[column(name = "id")]
    id: &'a str,
    #[column(name = "app")]
    app: &'a str,
    #[column(name = "error_code")]
    error_code: Option<&'a str>,
    #[column(name = "content")]
    content: &'a str,
}

type Context = (Cow<'static, str>, ContextValues);

// the two halves of the context split are views over the same slice, neither is materialized
struct SingleContext<'a>(&'a [Context]);

struct MultiContext<'a>(&'a [Context]);

impl<'a> SingleContext<'a> {
    fn entries(&self) -> impl Iterator<Item = (&'a str, &'a str)> {
        self.0.iter().filter_map(|(key, values)| match values.as_slice() {
            [value] => Some((key.as_ref(), value.as_str())),
            _ => None,
        })
    }
}

impl<'a> MultiContext<'a> {
    fn entries(&self) -> impl Iterator<Item = (&'a str, &'a [String])> {
        self.0.iter().filter(|(_, values)| values.len() != 1).map(|(key, values)| (key.as_ref(), values.as_slice()))
    }
}

impl WriteColumn for SingleContext<'_> {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_map(|map| self.entries().try_for_each(|(key, value)| map.entry(key, value)))
    }
}

impl WriteColumn for MultiContext<'_> {
    fn write_column(&self, writer: &mut ColumnWriter) -> Result<(), Exception> {
        writer.write_map(|map| self.entries().try_for_each(|(key, values)| map.entry(key, values)))
    }
}

pub(crate) async fn action_message_handler(
    state: &AppState,
    messages: Vec<Message<ActionMessage>>,
) -> Result<(), Exception> {
    // insert first, storing the logs matters more than alerting;
    // a failed insert still alerts, a clickhouse outage must not silence app errors
    let result = insert_to_clickhouse(&state.clickhouse, &messages).await;
    for message in &messages {
        state.alert_service.process_action(&message.payload);
    }
    result
}

async fn insert_to_clickhouse(clickhouse: &ClickHouse, messages: &[Message<ActionMessage>]) -> Result<(), Exception> {
    let mut actions = Vec::with_capacity(messages.len());
    let mut traces = vec![];
    for message in messages {
        let payload = &message.payload;
        // logs are only carried by traced or failed actions, so the trace batch is usually much smaller
        if let Some(content) = payload.logs.as_deref() {
            traces.push(TraceRow {
                timestamp: payload.timestamp,
                id: &payload.id,
                app: &payload.app,
                error_code: payload.error_code.as_deref(),
                content,
            });
        }
        actions.push(to_action_row(payload));
    }

    clickhouse.insert(&actions).await?;
    if !traces.is_empty() {
        clickhouse.insert(&traces).await?;
    }
    Ok(())
}

fn to_action_row(payload: &ActionMessage) -> ActionRow<'_> {
    // a single ref_id goes into ref_id; multiple ref_ids go into ref_ids
    let (ref_id, ref_ids) = match payload.ref_ids.as_deref() {
        Some([id]) => (Some(id.as_str()), [].as_slice()),
        Some(ids) => (None, ids),
        None => (None, [].as_slice()),
    };

    ActionRow {
        timestamp: payload.timestamp,
        id: &payload.id,
        app: &payload.app,
        host: &payload.host,
        severity: payload.severity.into(),
        kind: &payload.kind,
        ref_id,
        ref_ids,
        error_code: payload.error_code.as_deref(),
        error_message: payload.error_message.as_deref(),
        // a single value goes into context; multiple values go into multi_context
        context: SingleContext(&payload.context),
        multi_context: MultiContext(&payload.context),
        stats: &payload.stats,
    }
}

#[cfg(test)]
mod tests {
    use framework::appender::ActionMessage;
    use framework::exception::Severity;
    use framework::json;
    use framework::time::DateTime;

    use super::to_action_row;

    fn message() -> ActionMessage {
        ActionMessage {
            id: "id".to_owned(),
            timestamp: DateTime::now(),
            app: "app".into(),
            host: "host".into(),
            kind: "message".into(),
            severity: Severity::Info,
            ref_ids: None,
            error_code: None,
            error_message: None,
            context: vec![],
            stats: vec![],
            logs: None,
        }
    }

    #[test]
    fn split_context() {
        let mut action = message();
        action.context = vec![
            ("subject".into(), vec!["log.action".to_owned()].into()),
            ("client".into(), vec!["a".to_owned(), "b".to_owned()].into()),
            ("empty".into(), vec![].into()),
        ];

        let row = to_action_row(&action);

        assert_eq!(row.context.entries().collect::<Vec<_>>(), [("subject", "log.action")]);
        assert_eq!(
            row.multi_context.entries().collect::<Vec<_>>(),
            [("client", ["a".to_owned(), "b".to_owned()].as_slice()), ("empty", [].as_slice())]
        );
    }

    // a repeated context key stays a repeated map entry rather than overwriting, which is what the
    // action's own context does; clickhouse resolves a lookup to the first one
    #[test]
    fn repeated_context_key() {
        let mut action = message();
        action.context =
            vec![("path".into(), vec!["/a".to_owned()].into()), ("path".into(), vec!["/b".to_owned()].into())];

        let row = to_action_row(&action);

        assert_eq!(row.context.entries().collect::<Vec<_>>(), [("path", "/a"), ("path", "/b")]);
    }

    #[test]
    fn deserialized_metadata_and_stats() {
        let mut action = message();
        action.stats.push(("elapsed".into(), 42));
        action.context.push(("subject".into(), vec!["log.action".to_owned()].into()));
        let encoded = json::to_json(&action).unwrap();
        let decoded: ActionMessage = json::from_json(&encoded).unwrap();

        let row = to_action_row(&decoded);

        assert_eq!(row.app, "app");
        assert_eq!(row.host, "host");
        assert_eq!(row.kind, "message");
        assert_eq!(row.stats, [("elapsed".into(), 42)]);
        assert_eq!(row.context.entries().collect::<Vec<_>>(), [("subject", "log.action")]);
    }

    #[test]
    fn single_ref_id() {
        let mut action = message();
        action.ref_ids = Some(vec!["1".to_owned()]);

        let row = to_action_row(&action);

        assert_eq!(row.ref_id, Some("1"));
        assert!(row.ref_ids.is_empty());
    }

    #[test]
    fn multiple_ref_ids() {
        let mut action = message();
        action.ref_ids = Some(vec!["1".to_owned(), "2".to_owned()]);

        let row = to_action_row(&action);

        assert_eq!(row.ref_id, None);
        assert_eq!(row.ref_ids, ["1".to_owned(), "2".to_owned()]);
    }

    #[test]
    fn without_ref_id() {
        let action = message();

        let row = to_action_row(&action);

        assert_eq!(row.ref_id, None);
        assert!(row.ref_ids.is_empty());
    }
}
