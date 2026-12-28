# ClickHouse client design

Code: [`lib/framework_clickhouse/src/lib.rs`](../lib/framework_clickhouse/src/lib.rs),
[`sql.rs`](../lib/framework_clickhouse/src/sql.rs),
[`column`](../lib/framework_clickhouse/src/column),
[`row`](../lib/framework_clickhouse/src/row),
[`types/decimal.rs`](../lib/framework_clickhouse/src/types/decimal.rs),
[`framework_macro/src/clickhouse`](../lib/framework_macro/src/clickhouse) · consumers:
[`log_processor_rs`](../app/log_processor_rs/src/nats/action_handler.rs),
[`log_processor`](../app/log_processor/src/kafka) · tests:
[`test/clickhouse_test`](../test/clickhouse_test/tests) · sibling:
[`action_log.md`](action_log.md), [`http_client.md`](http_client.md)

A client over the ClickHouse http interface, built on the framework's `HttpClient`: four statements
(`execute`, `select_one`, `select_all`, `insert`), a row derive and the column types rust has no type for.
Each statement opens an action-log span and records write/read stats.

It replaced the official `clickhouse` crate. The apps use a small part of it, adapting its http client, row
and bind traits took more code than it saved, and it brought 46 more crates into `log_processor`.

## Transport

- `http://` within the cluster, `https://` for a server behind a load balancer; the scheme of the url decides.
  Https negotiates `h2` / `http/1.1`, and the certificate must be trusted by the platform.
- Sql is the body of a query. For an insert the sql is in the url and the body is the rows, as `RowBinary`
  with `Content-Encoding: lz4`; rows are compressed as they are written, so a batch is held only compressed.
  The lz4 block size is fixed at 256KB: by default the encoder takes it from the first write, so one large trace
  first in a batch made it allocate 4MB blocks. Responses are not compressed.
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
| row data (`RowBinary`) | `WriteColumn` | i64 milliseconds |
| query param (sql) | `QueryParam` | `'2026-07-15T12:30:45Z'`, parsed by the server |

The framework's `DateTime` and `Date` are used in a row as they are, there is no wrapper to forget: they are written
as what a `DateTime64(3)` and a `Date` column hold, i64 milliseconds and u16 days. A column of another precision, or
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

`RowBinary` carries `Decimal64(S)` as the raw i64 scaled by `10^S`. It has no serde impl: that integer in json would
be a wrong amount, an api converts it on its own terms. Conversion to and from f64 exists for callers, but the
stored value and its `Debug` form are computed on integers, so they stay exact past the 15–16
significant digits f64 keeps. `S > 18` fails at compile time through const eval overflow.

### `Enum8` is only a column

A clickhouse `Enum8` column is an `Int8` on the wire. `#[derive(Enum8)]` generates
`WriteColumn`/`ReadColumn` over the variant's explicit discriminant, and rejects a discriminant that
does not fit in i8 or a variant carrying fields. The enum is free to derive serde for its name in json.
Reading an unknown value is an error rather than a fallback variant — a value the schema does not have means
the rust enum and the table have diverged, and a silent default would hide it.

## Params are written as literals

`execute`/`select_one`/`select_all` take `&[&dyn QueryParam]`, the same shape as `framework_postgres`, and each
`?` in the sql is replaced by the literal of the corresponding param, in order (`??` is a literal `?`). A
count that doesn't match is an error. `?fields` is replaced by the fields of the row type.

`QueryParam` is implemented for the types that have a literal, not for every column type: a type without
one fails to compile instead of being bound in the wrong form. An `Enum8` value is bound as its number, e.g. `Level::Warn as i32`.

`Debug` is part of the bound because the sql and its params are written to the action log on every
statement. That is also why `Date`/`DateTime`/`Decimal64` implement `Debug` by hand: the log
should show `2026-07-15`, not the nested debug of the inner type, and not a raw scaled integer.

## Rows are derived, not serialized

`#[derive(ClickHouseRow)]` maps a struct as `PostgresRow` of [postgres](postgres.md#rows-have-the-same-names-for-every-database)
does, the table and every column are named explicitly:

```rust
#[derive(ClickHouseRow)]
#[table(name = "stat")]
struct StatRow<'a> {
    #[column(name = "timestamp")]
    timestamp: DateTime,
    ..
}
```

Rows were plain serde structs before. That made a json concern of every column: `Decimal64` and `Enum8` took the
serde impl of their type for the binary form, `rename` meant both, and a type no column has failed at runtime. Now a
data model has no serde attribute, an api type no table, and a type can be both only by saying so twice.

What a struct can do follows from what it is, misuse doesn't compile:

| struct | `insert` | `select` |
|---|---|---|
| `#[table]`, owns its data | yes | yes |
| `#[table]`, has a lifetime | yes | no, there is nothing to borrow from once the response is dropped |
| no `#[table]`, a query result | no | yes |

- `insert` takes the table and the columns from the row type.
- `select` matches a struct with the returned columns by name, in any order, and they must be the same set.
  Any other type reads the only column. A tuple is not a row, as in postgres: it is matched by position, so two
  columns of one type could be swapped in the sql with no error.
- A row that owns its data derives both sides, so all its columns must be readable; a write only view borrows.

**A value is a column by `WriteColumn` / `ReadColumn`.** The number types are `i32`, `i64`, `u64` and
`Decimal64<S>`, the same without `u64` as a param; any other doesn't compile. Add another one when a table needs it.
Fewer types leave fewer ways to pick one that doesn't match the column.

A server function can return a type that is not supported, which has to be converted in sql:

- `avg()` and division return `Float64`, e.g. `toDecimal64(avg(price), 6)`
- `sum()` of a `Decimal64` returns a 128 bit decimal, e.g. `toDecimal64(sum(price), 6)`

### Types are checked on select, not on insert

`RowBinary` does not describe itself, a value of another type reads as a wrong one with no error, e.g. an `avg()`,
which is `Float64`, into an `i64`.

- **`select` compares the types.** The response carries the type of every column (`RowBinaryWithNamesAndTypes`), and
  each `ReadColumn` says which it reads. They are compared once per query, also if it returns no rows, and a mismatch
  is `row type does not match columns`. It costs no request; every query is a mapping of its own, so a test of one
  says nothing of the next.
- The match is exact: `count()` is `u64`, `Decimal64<S>` needs the same scale, `Option` a `Nullable` column and a
  `Nullable` column an `Option`. `LowCardinality` and a timezone don't matter, they don't change the value, and
  `bool` also reads `UInt8`, which is what a comparison returns. The names and values of an `Enum8` are not compared.
- **`insert` doesn't.** It would take a `DESCRIBE TABLE` and a cache that an `ALTER TABLE` makes stale, for a mapping
  that is fixed per table. Most mistakes of a different width fail on the server as unreadable data; one of the same
  width, e.g. a `Decimal64` of another scale, stores a wrong value. A row that is also selected is checked by reading
  it back, for one that is only inserted check a new table with `toString(..)`.

A `Tuple` column is not supported.

### A borrowed row is how a consumer avoids copying a message it already has

The consumers here turn a batch of messages into a batch of rows and write it immediately. An owned
row forces a copy of every string out of the message, for a row that dies at the end of the call.
[`log_processor`](../app/log_processor/src/kafka) is the clear case: every row borrows from
the original batch; see [log processor](log_processor.md).

### A `Map` column is a `HashMap`, a slice of pairs or a view

A `HashMap` works, and so does the app's own data. A message that already carries its key/value pairs
as an ordered `Vec` — which [the action record](action_log.md) does, deliberately — is written as
the slice of pairs it is. Only entries that are split, converted
or merged need a small view that implements `WriteColumn` with `write_map`, e.g. `SingleContext` in
[`log_processor_rs`](../app/log_processor_rs/src/nats/action_handler.rs). Neither builds a `HashMap` per row.
The entries are counted as they are written, so a view doesn't iterate twice.

Two properties follow from `Map` being an array of tuples in clickhouse, and both are relied on:

- **Order survives.** The insertion order a record kept end to end reaches the column.
- **A key may repeat.** Clickhouse accepts a duplicate key and resolves `map['key']` to the first.
  A `HashMap` row would have kept only the last, silently dropping a value the producer meant to
  record.

Log consumers rely on the [reserved framework-key convention](action_log.md#framework-keys-are-reserved-by-convention):
application context and stats must not collide with framework-generated keys. They intentionally
omit collision handling and overwrite-precedence guarantees to keep writing a row simple and avoid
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

- **No schema check on insert.** A rust row whose columns drifted from the table fails at the first insert, at runtime,
  per app, and [types are not checked](#types-are-checked-on-select-not-on-insert).
- **The order of a `Map` column is lost on the way out**, if it is read into a `HashMap`; `Vec<(K, V)>` keeps it.
- **No `Decimal64` arithmetic.** It converts and compares; anything else goes through f64 and gives
  up the exactness the storage has.
