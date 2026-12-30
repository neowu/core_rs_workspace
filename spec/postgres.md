# Postgres design

Code: [`framework_postgres/src/repository.rs`](../lib/framework_postgres/src/repository.rs),
[`connection.rs`](../lib/framework_postgres/src/connection.rs),
[`connection/startup.rs`](../lib/framework_postgres/src/connection/startup.rs),
[`message`](../lib/framework_postgres/src/message),
[`column`](../lib/framework_postgres/src/column),
[`row.rs`](../lib/framework_postgres/src/row.rs),
[`transaction.rs`](../lib/framework_postgres/src/transaction.rs),
[`framework/src/pool.rs`](../lib/framework/src/pool.rs),
[`framework/src/tcp.rs`](../lib/framework/src/tcp.rs) · siblings:
[`valkey.md`](valkey.md), [`clickhouse.md`](clickhouse.md),
[`benchmark/http_server.md`](benchmark/http_server.md)

## Design decisions

### Own client over a tcp socket, no driver

A socket, the message codec, the column types and `ResourcePool`, as [`framework_valkey`](valkey.md). It replaced
`tokio-postgres`: apps use a small part of it, its traits can't be implemented for the framework's `Date` / `DateTime`
without wrapper types, and it brought 30 more crates into an app.

The connection has no background task: a statement writes its messages, then reads the reply on the caller's task.
Rows are decoded from the read buffer, with no allocation for the row itself.

Not supported until needed: TLS, `COPY`, `LISTEN`, cursors, several hosts in the url. A statement with an unsupported
reply fails. The codec is generic over the stream, so TLS only changes how a connection is opened.

### Login is SCRAM-SHA-256 or trust

MD5 is deprecated by postgres and not supported, a role with an md5 password has to set it again. A cleartext password
is refused, it needs TLS. The password must be ascii, others need SASLprep. The server has to prove it knows the
password too. The password is read on every connect, which is where a short lived token will be fetched.

The session is `TimeZone=UTC` whatever the default of the server, so what sql does with a time doesn't depend on it.

### A statement is one round trip, params declare their types

Parse, bind and execute are sent together, also the first time. That needs the type of a param before the server
describes the statement, so every rust type declares one (`WriteColumn::OID`), e.g. `i64` is `bigint`, `String` is
`text`. The server converts a param to the column or rejects the statement:

- `i64` works with an `integer` or `numeric` column, a value out of range is an error.
- A `DateTime` is written to a `timestamp` column as utc. It can't be read back, see below. Use `timestamptz`.
- `char(n)` and `citext` compare as `text`: an index on the column is not used, and `citext` is case sensitive. Use
  `text` / `varchar`, or cast the param in raw sql.

### Column types

`bool`, `i32`, `i64`, `f64`, `String`, `Uuid`, `Json<T>` (`jsonb` or `json`), framework `Date` and `DateTime`, and
`Option` of them. A `Vec` or slice is a param only, for `= ANY($n)`. Any other type doesn't compile, add one when a
table needs it.

Types are checked on select, once per query: a value doesn't describe itself, and one of another type would be read as
a wrong one. The match is exact, e.g. `integer` is `i32` only, and `sum(bigint)`, which is `numeric`, has to be cast.
A null for a field that isn't `Option` is an error. `infinity` is out of range.

### Repository statements are prepared once per connection

Every `repository` call executes a prepared statement from the connection's statement cache.
Repository sql comes from the entity macros or the condition builder, so the set of distinct
statements is small and bounded. To keep it bounded, `is_in` binds the list as one array param
(`column = ANY($n)`), so sql does not vary by list size. Same sql with params of other types, e.g. from two entities of
one table, runs unprepared.

The raw sql helpers in `database.rs` are not cached, their sql is arbitrary and the cache has no
eviction.

### Empty `is_in` values and empty `updates` are rejected

Both return an exception rather than generating invalid sql or silently matching nothing.
`is_in` returns `Result`, so the error surfaces where the condition is built.

### Null conditions use `is_null` / `not_null`

`eq(None)` binds NULL and generates `column = $n`, which never matches in SQL. Match NULL with
`is_null()`.

### A connection is discarded after an error, except a constraint violation

A connection is broken from the moment a statement is sent until its reply is fully read, and a broken one is dropped
at release instead of returned to the pool. This covers a timed out query still in flight (cancel is best effort and
racy, reuse could stall or cancel the next borrower's query) and a call dropped by the caller (its own timeout,
`select!`), whose query still runs and may abort the transaction.

An error reply leaves the connection in sync, but only a constraint violation (sqlstate class 23, e.g. unique
violation) keeps it: these are expected, and a reconnect costs a login. Any other error discards, since it can come
from the state of the connection: after `ALTER TABLE` a cached statement fails with `cached plan must not change result
type` until it is prepared again.

A connection still in a transaction, e.g. by a raw `BEGIN`, is not returned to the pool either. A row that can't be
mapped or a param that can't be written is no fault of the connection.

### Transactions are explicit guards, statements take an `Executor`

`db.begin()` returns a `Transaction` that pins one pooled connection, ended by `commit()` or
`rollback()`. `repository` and `database` functions take `impl Executor`: `&db` checks out a
connection per call, `&mut tx` runs on the pinned one, so the same functions serve both and which
statements are in a transaction is visible at the call site. A closure style
(`db.transaction(|tx| ..)`) was rejected, async closures borrowing `tx` cannot express a `Send`
future. No nested transactions / savepoints, no isolation level options yet.

### Transaction failure handling

- Dropped without commit or rollback (e.g. early return by `?`): the connection is discarded, never returned to the
  pool mid transaction.
- After a failed or timed out statement every later statement and `commit()` in that transaction fail fast. This also
  guards against postgres turning `COMMIT` of an aborted transaction into a silent rollback. `rollback()` on a broken
  connection returns ok, the discarded connection is rolled back by the server.
- A transaction holds its connection until it ends, avoid awaiting non-db work inside it.

### Pool trusts an idle resource up to `max_idle_time`, no validation

A resource keeps its `created_time` across checkouts. `max_life_time` (1 hour) is its physical age,
`max_idle_time` (5 min) is the time since its last return. At checkout a resource closed while idle
(`is_closed`), past `max_life_time` or idle past `max_idle_time` is dropped, anything else is reused
without a validation round trip. At release a closed or expired resource is not returned.

There is no validation query: a server shutdown closes the socket, which a non blocking read at checkout sees without a
round trip, and a
probe on a silently dropped connection only hangs until the checkout timeout. A connection that
dies right before use fails one statement, is marked broken and discarded.

### Pool reuses the most recently returned, idle ones are evicted at release

Checkout takes the most recently returned resource, so a hot set serves steady traffic and the rest
go cold at the front of the queue. Each release drops the ones idle past `max_idle_time` from the
front, the pool shrinks after a burst. There is no background task: with no release at all nothing
is evicted, the idle ones stay open and are dropped by the next checkout or release.

### TCP keepalive detects dead peers

Connections probe after 25s of silence, then every 2s, and close after 3 unanswered probes (the
OS default is 2 hours idle, 75s interval and 9 retries). The probes keep idle
connections tracked by the network (GCP VPC forgets a TCP connection idle for about 10 min), and a
peer gone without closing (failover, host crash) closes the socket within about 30s, which the pool
sees as `is_closed`. Probes are sent by the kernel and answered by the peer kernel, so they also
run while a statement waits for its result: a slow query on a live server is never closed, and one
on a dead server fails in about 30s instead of at the query timeout. 3 probes, not 1: a single lost
packet must not fail a long running statement, the short interval keeps detection at about 30s.

### TCP user timeout bounds a statement written to a dead peer

Keepalive does not probe while sent data is unacknowledged, the kernel retransmits for about 15
min. A statement written to a connection that died moments ago (the pool reuses the most recently
returned) would hang until the query timeout, which may be minutes for a warehouse workload.
`tcp_user_timeout` of 30s closes the socket instead, the same bound as keepalive. Linux only.

`framework::tcp` sets both for every client that owns its socket, `HttpClient` included.

### Checkout timeout covers the whole checkout

`DbConfig::checkout_timeout` (default 5s) bounds permit wait and creation together. A connect stalled in auth fails the
checkout instead of holding a permit forever.

### Connect is retried until the checkout timeout, login is not

A server that restarts or moves to another node refuses connections, and its dns name may not resolve. The tcp connect,
dns included, is retried every 1s, so a request that arrives within `checkout_timeout` of the server being back
succeeds instead of failing. Nothing was sent yet, so it can't run a statement twice.

- The retry has no deadline of its own, the pool cancels it: `checkout_timeout` is the only control. An attempt is
  limited to 2s, a stale address that never answers must not take all of it.
- Which errors are retried is decided by the step, not by error type: anything after connect fails at once, e.g. a wrong
  password. Trade off: so does a server that accepts but is still starting up, and a wrong host name takes the whole
  timeout to fail.
- The error is a checkout timeout, the cause of each attempt is in the trace of the action.
- While the server is down a request holds on for `checkout_timeout` instead of failing fast.

`framework::tcp` has it for the pooled clients. Nats has several servers and tries the next one instead.

### Pool capacity is a cap, connections open lazily

`DbConfig::pool_max_size` (default 50) caps concurrent connections, connections are created on
checkout, so a sequential caller holds about one. Idle time, life time and keepalive stay fixed
until a case needs them.

### One pool per database, caching is the application's

A postgres connection is bound to its database, so reading across databases needs one `Database`
per database. The application creates and caches them (e.g. a map by name), the framework has no
registry: cache limits, eviction and a total connection budget are application policy.

### `Database` is not `Clone`

Like `HttpClient`, a `Database` is a plain value that owns its pool, calls borrow `&self`. Handlers
and jobs borrow `&S`, so a task that outlives them (`spawn_action!` needs `'static`) holds an `Arc`
of what it uses: `Arc<Database>`, or the service that owns it. Shared ownership stays explicit and
at the level that needs a second owner, the same rule for framework clients and app services.

### Errors carry `DB_ERROR` and the pool identity

Every error from postgres or the pool (connect, checkout timeout, statement, query timeout, row
mapping, broken transaction) has code `DB_ERROR`, keeping the cause chain. Checkout, statement and
timeout errors name the pool `url`, so apps with several pools can tell which failed. By convention
the url never holds credentials (user / password are separate `DbConfig` fields). The url is leaked once per
`Database`, which is meant to be created once and kept, not per request. Argument errors (empty `is_in` / `updates`) have
no code.

The message has no server text, which can contain data and becomes the error response of an api. The server's message,
sqlstate, detail and hint are in the source. More than one row for `select_one` is `MORE_THAN_ONE_ROW`.

### `#[derive(PostgresRow)]` maps a struct, `#[table]` decides what it can do

```text
#[table(name = "table_name")]     // on the struct, without it the struct is a query result
#[primary_key(auto_increment)]    // excluded from INSERT, must be `Option<i64>`, only one allowed
#[primary_key]                    // assigned pk, included in INSERT
#[column(name = "column_name")]   // required on every field, explicit over field name convention
```

| struct | select by raw sql | `repository` select, update, delete | insert |
|---|---|---|---|
| no `#[table]`, a query result | yes | no | no |
| `#[table]` | yes | yes | no, `insert_ignore` and `upsert` need a key |
| `#[table]` with a primary key | yes | yes | yes, by `insert_with_auto_increment_id` if auto increment |

With `#[table]` it also generates a const per column, e.g. `User::NAME`, to build conditions and updates with. A call the
struct has no attribute for doesn't compile.

`upsert` returns whether the row was inserted, by `RETURNING old`, which needs PostgreSQL 18. An update that changes
nothing is still an update.

Columns of a result no field names are ignored. A tuple is not a row: it is matched by position, so two columns of one
type could be swapped with no error. Any other type reads the first column.

### Rows have the same names for every database

There is no shared code or trait, databases differ in what a row can do, but a concept has one name:

| | name |
|---|---|
| derive | `<Database>Row`: `PostgresRow`, `ClickHouseRow` |
| attributes | `#[table(name)]`, `#[column(name)]` |
| traits | `SelectRow`, `InsertRow`, `ReadColumn`, `WriteColumn`, `QueryParam` |
| functions | `execute`, `select_one`, `select_all`, `insert` |

`Row`, not `Entity` or `Table`: an instance is a row whether it comes from a table or a query, and one of ClickHouse has
no identity. The database is in the name of the derive since one macro crate can't export two of the same name, and a
crate [doesn't re-export](lint.md#foreign-re-exports) one of another. What only one database has keeps a name of its own,
e.g. `TableRow` and `InsertAutoIncrementRow` of postgres.
