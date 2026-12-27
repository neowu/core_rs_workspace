# ClickHouse client design

Code: [`lib/framework_clickhouse/src/lib.rs`](../lib/framework_clickhouse/src/lib.rs),
[`sql.rs`](../lib/framework_clickhouse/src/sql.rs),
[`row_binary`](../lib/framework_clickhouse/src/row_binary),
[`framework/src/time`](../lib/framework/src/time),
[`types/decimal.rs`](../lib/framework_clickhouse/src/types/decimal.rs),
[`framework_macro/src/clickhouse/enum8.rs`](../lib/framework_macro/src/clickhouse/enum8.rs) · consumers:
[`log_processor_rs`](../app/log_processor_rs/src/nats/action_handler.rs),
[`log_processor`](../app/log_processor/src/kafka) · tests:
[`test/clickhouse_test`](../test/clickhouse_test/tests) · sibling:
[`action_log.md`](action_log.md), [`http_client.md`](http_client.md)

A client over the ClickHouse http interface, built on the framework's `HttpClient` and serde: four
statements (`execute`, `select_one`, `select_all`, `insert`) and the column types serde has no rust type for.
Each statement opens an action-log span and records write/read stats.

It replaced the official `clickhouse` crate. The apps use a small part of it, adapting its http client, row
and bind traits took more code than it saved, and it brought 46 more crates into `log_processor`.

## Transport

- `http://` within the cluster, `https://` for a server behind a load balancer; the scheme of the url decides.
  Https negotiates `h2` / `http/1.1`, and the certificate must be trusted by the platform.
- Sql is the body of a query. For an insert the sql is in the url and the body is the rows, as `RowBinary`
  with `Content-Encoding: lz4`; rows are compressed as they are written, so a batch is held only compressed.
  Responses are not compressed.
- `wait_end_of_query=1`: the server holds the response until the query completes, so an error always comes
  with its status, never in the middle of a `200` body. The client reads the whole response as well.
- A statement times out after 10 minutes: long enough for the daily archive, which is one
  `INSERT INTO FUNCTION gcs(..) SELECT`, and a server that hangs can't block a handler forever. A load balancer
  in between must allow as long. On timeout the outcome is unknown, the server may still complete it.
- No retry, a failed insert may have been stored.
- Idle connections are dropped after 2s, shorter than the `keep_alive_timeout` of any server (it was 3s by
  default), so an insert doesn't race with the server closing the connection.
- User and password are sent as `X-ClickHouse-User` / `X-ClickHouse-Key`, and the password is marked sensitive,
  so it is not logged with the headers.
- A statement also shows as an `http` span with `http_*` stats, nested in the `clickhouse` one.

## One value, two forms

The same value has different forms in a row and in sql:

| path | written by | carries a `DateTime` as |
|---|---|---|
| row data (`RowBinary`) | serde | i64 milliseconds |
| query param (sql) | `QueryParam` | `'2026-07-15T12:30:45Z'`, parsed by the server |

The framework's `DateTime` and `Date` are used in a row as they are, there is no wrapper to forget. Their serde
impls branch on `is_human_readable`: text in json, and in a binary format what a `DateTime64(3)` and a `Date` column
hold, i64 milliseconds and u16 days. `RowBinary` is the only binary format in use. A column of another precision, or
`Date32`, needs a newtype of its own. `Decimal64<S>` is a newtype, the framework has no decimal.

The two forms are not interchangeable:

- `Date` binds as `'YYYY-MM-DD'`, because the server refuses to compare `Date` with a number.
- `DateTime` binds as RFC3339 for the same reason: the millis form compares as a plain number
  against `DateTime64` and silently matches **nothing** — no error, no rows.
- `Decimal64<S>` binds as `'12.345678'::Decimal64(6)`: the raw i64 would compare as an integer, and a bare
  literal is a Float64.

`Option<T>` works as-is for a `Nullable` column, so there is no `::option` helper variant.

### Range is checked on the way out, not clamped

`Date` is u16 days from 1970-01-01, so it ends at 2149-06-06. The server **clamps** anything past
that silently, so writing the row fails instead. A row that cannot be represented is an error,
not a row with a different date in it.

### `Decimal64<S>` is integer math

`RowBinary` carries `Decimal64(S)` as the raw i64 scaled by `10^S`, which is exactly what
`#[serde(transparent)]` over i64 gives. Conversion to and from f64 exists for callers, but the
stored value and its `Debug` form are computed on integers, so they stay exact past the 15–16
significant digits f64 keeps. `S > 18` fails at compile time through const eval overflow.

### `Enum8` derives serde, not a clickhouse trait

A clickhouse `Enum8` column is an `Int8` on the wire. `#[derive(Enum8)]` generates
`Serialize`/`Deserialize` over the variant's explicit discriminant, and rejects a discriminant that
does not fit in i8 or a variant carrying fields. Deserialization of an unknown value is an error
rather than a fallback variant — a value the schema does not have means the rust enum and the table
have diverged, and a silent default would hide it.

The derive lives in `framework_macro`, because a proc macro crate cannot use its own derive; its
serde behaviour is covered by a unit test in `framework::json` instead, the one library crate that
depends on both the derive and serde.

## Params are written as literals

`execute`/`select_one`/`select_all` take `&[&dyn QueryParam]`, the same shape as `framework_postgres`, and each
`?` in the sql is replaced by the literal of the corresponding param, in order (`??` is a literal `?`). A
count that doesn't match is an error. `?fields` is replaced by the fields of the row type.

`QueryParam` is implemented for the types that have a literal, not for everything `Serialize`: a type without
one fails to compile instead of being bound in the wrong form. An `Enum8` value is bound as its number, e.g. `Level::Warn as i32`.

`Debug` is part of the bound because the sql and its params are written to the action log on every
statement. That is also why `Date`/`DateTime`/`Decimal64` implement `Debug` by hand: the log
should show `2026-07-15`, not the nested debug of the inner type, and not a raw scaled integer.

## Rows are plain serde structs

There is no row derive. The columns are the fields as serde names them, so `#[serde(rename = ..)]` works:

- `insert` takes the columns from the first row it writes, and lists them in the sql. Every row must
  write every field, so `skip_serializing_if` is an error.
- `select` asks `T` for its fields by starting to deserialize it (`RowType`), before the query is sent. A struct
  is matched with the returned columns by name, in any order, and they must be the same set; a tuple is
  matched by position; any other type reads the only column.

**The number types are `i32`, `i64`, `u64` and `Decimal64<S>`** in a row, the same without `u64` as a param; add
another one when a table needs it. Fewer types leave fewer ways to pick one that doesn't match the column, which
nothing would catch. Any other is an error when the row is written or read, and doesn't compile as a param. `i8`
and `u16` pass in a row only because `Enum8` and `Date` are written as them.

A server function can return a type that is not supported, which has to be converted in sql:

- `avg()` and division return `Float64`, e.g. `toDecimal64(avg(price), 6)`
- `sum()` of a `Decimal64` returns a 128 bit decimal, e.g. `toDecimal64(sum(price), 6)`

`RowBinary` does not describe itself, and **types are not checked**: a rust type of the same width as the column
but of another kind, e.g. `i64` for a `Float64` column or a `Decimal64` of another scale, gives a wrong value and
no error. A select of a different width can also return a wrong number of rows, e.g. two `Int32` rows read as one
`i64`. The official crate checked them against `DESCRIBE TABLE`. Most mistakes of a different width fail on the
server as unreadable data, so check a new table by reading a row back as text.

A struct within a row (`Tuple` column) is not supported, a rust tuple is.

### A borrowed row is how a consumer avoids copying a message it already has

The consumers here turn a batch of messages into a batch of rows and write it immediately. An owned
row forces a copy of every string out of the message, for a row that dies at the end of the call.
[`log_processor`](../app/log_processor/src/kafka) is the clear case: every row borrows from
the original batch; see [log processor](log_processor.md).

### A `Map` column is anything that serializes as a map

A `HashMap` works, and so does a view of the app's own data. A message that already carries its key/value pairs
as an ordered `Vec` — which [the action record](action_log.md) does, deliberately — is written as
the slice of pairs it is, a map and an array of tuples have the same bytes. Only entries that are split, converted
or merged need a small wrapper that serializes as a map, e.g. `SingleContext` in
[`log_processor_rs`](../app/log_processor_rs/src/nats/action_handler.rs). Neither builds a `HashMap` per row.
The length must be known up front.

Two properties follow from `Map` being an array of tuples in clickhouse, and both are relied on:

- **Order survives.** The insertion order a record kept end to end reaches the column.
- **A key may repeat.** Clickhouse accepts a duplicate key and resolves `map['key']` to the first.
  A `HashMap` row would have kept only the last, silently dropping a value the producer meant to
  record.

Log consumers rely on the [reserved framework-key convention](action_log.md#framework-keys-are-reserved-by-convention):
application context and stats must not collide with framework-generated keys. They intentionally
omit collision handling and overwrite-precedence guarantees to keep serialization simple and avoid
extra allocations and hashing.

## Behaviour

- **`insert` does not use `async_insert`.** The server turns it on by default (26.8), so the client sends
  `async_insert=0`. With `wait_for_async_insert=0` it produced **silent data loss** — no error on either side,
  nothing in `system.asynchronous_insert_log`. The insert waits for the server, and a message handler waits with it.
- **Every statement opens a `clickhouse` span** and records `clickhouse_write_rows` /
  `clickhouse_write_bytes` on a write, `clickhouse_read_rows` on a read, so a slow or oversized
  query is visible in the action that issued it without extra instrumentation.
- **DNS failure falls back to the last resolved addrs**, always on, see
  [http client](http_client.md#fallback-dns-cache).
- **`select_one` fails with `MORE_THAN_ONE_ROW`** if the query returns more than one row, same as
  `framework_postgres`: which row came first would be arbitrary. To take one of many, order them and use `LIMIT 1`.
- **One batch is one insert.** Nothing is buffered across calls, and an insert of no rows sends nothing.
- **An error message carries only the exception name of the server, the trace carries the rest.** A failed call
  is `CLICKHOUSE_ERROR` with a message like `failed to call clickhouse, error=UNKNOWN_TABLE`.
  The name is parsed from the server's error text (`... (NAME) (version ...)`), or `BAD_RESPONSE` if there is
  none, e.g. from a load balancer. An http failure, including a timeout, has no name. The full error stays in the
  backtrace as the source.
  The message is kept short because it becomes the action's `error_message` and the api / nats
  error response, and the full server text can contain sql and schema details.
- **A row or param that can't be written or read fails with its own message and no code**, e.g. `row type does not
  match columns`: it is a bug of the app, not a failure of ClickHouse. The columns are in the action log.

## Known gaps

- **No schema check.** A rust row whose columns drifted from the table fails at the first insert, at runtime,
  per app, and types are not checked at all, see [rows](#rows-are-plain-serde-structs).
- **The order of a `Map` column is lost on the way out**, if it is read into a `HashMap`.
- **No `Decimal64` arithmetic.** It converts and compares; anything else goes through f64 and gives
  up the exactness the storage has.
