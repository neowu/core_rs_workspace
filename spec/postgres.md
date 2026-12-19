# Postgres design

Code: [`framework_postgres/src/repository.rs`](../lib/framework_postgres/src/repository.rs),
[`framework_postgres/src/connection.rs`](../lib/framework_postgres/src/connection.rs),
[`framework_postgres/src/transaction.rs`](../lib/framework_postgres/src/transaction.rs),
[`framework/src/pool.rs`](../lib/framework/src/pool.rs) · siblings:
[`benchmark/http_server.md`](benchmark/http_server.md)

## Design decisions

### Repository statements are prepared once per connection

Every `repository` call executes a prepared `Statement` from the connection's statement cache, never
a sql string: tokio-postgres prepares a string on every call, an extra round trip per query.
Repository sql comes from the entity macros or the condition builder, so the set of distinct
statements is small and bounded. To keep it bounded, `is_in` binds the list as one array param
(`column = ANY($n)`), so sql does not vary by list size.

### Empty `is_in` values and empty `updates` are rejected

Both return an exception rather than generating invalid sql or silently matching nothing.
`is_in` returns `Result`, so the error surfaces where the condition is built.

### Null conditions use `is_null` / `not_null`

`eq(None)` binds NULL and generates `column = $n`, which never matches in SQL. Match NULL with
`is_null()`.

### Connections with any error are discarded

Any statement error, timeout, or statement future dropped before completion (e.g. by the caller's
own timeout or `select!`) marks the connection broken, it is dropped at release instead of
returned to the pool. Error types are not distinguished, log / trace explain the cause. This covers
a timed out query still in flight (cancel is best effort and racy, reuse could stall or cancel the
next borrower's query), a cancelled statement whose sent query still runs and may abort the
transaction, and a failed statement inside a transaction, the trade off is a reconnect
after expected errors such as unique violation.

The raw sql helpers in `database.rs` are not cached, their sql is arbitrary and the cache has no
eviction.

### Transactions are explicit guards, statements take an `Executor`

`db.begin()` returns a `Transaction` that pins one pooled connection, ended by `commit()` or
`rollback()`. `repository` and `database` functions take `impl Executor`: `&db` checks out a
connection per call, `&mut tx` runs on the pinned one, so the same functions serve both and which
statements are in a transaction is visible at the call site. A closure style
(`db.transaction(|tx| ..)`) was rejected, async closures borrowing `tx` cannot express a `Send`
future. No nested transactions / savepoints, no isolation level options yet.

### Transaction failure handling

- Dropped without commit or rollback (e.g. early return by `?`): the connection is marked broken
  and discarded, never returned to the pool mid transaction.
- A failed or timed out statement marks the connection broken (see above), every later statement
  and `commit()` in that transaction fail fast. This also guards against postgres turning `COMMIT`
  of an aborted transaction into a silent rollback. `rollback()` on a broken connection returns ok,
  the discarded connection is rolled back by the server.
- A transaction holds its connection until it ends, avoid awaiting non-db work inside it.

### Pool trusts an idle resource up to `max_idle_time`, no validation

A resource keeps its `created_time` across checkouts. `max_life_time` (1 hour) is its physical age,
`max_idle_time` (5 min) is the time since its last return. At checkout a resource closed while idle
(`is_closed`), past `max_life_time` or idle past `max_idle_time` is dropped, anything else is reused
without a validation round trip. At release a closed or expired resource is not returned.

There is no validation query: a server shutdown closes the socket and shows as `is_closed`, and a
probe on a silently dropped connection only hangs until the checkout timeout. A connection that
dies right before use fails one statement, is marked broken and discarded.

### Pool reuses the most recently returned, idle ones are evicted at release

Checkout takes the most recently returned resource, so a hot set serves steady traffic and the rest
go cold at the front of the queue. Each release drops the ones idle past `max_idle_time` from the
front, the pool shrinks after a burst. There is no background task: with no release at all nothing
is evicted, the idle ones stay open and are dropped by the next checkout or release.

### TCP keepalive detects dead peers

Connections probe after 25s of silence, then every 2s, and close after 3 unanswered probes (the
driver default is 2 hours idle, the OS default 75s interval and 9 retries). The probes keep idle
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
`tcp_user_timeout` of 30s closes the socket instead, the same bound as keepalive. Linux only, the
driver ignores it elsewhere.

### Checkout timeout covers the whole checkout

`checkout_timeout` bounds permit wait and creation together. A connect stalled in auth fails the
checkout instead of holding a permit forever.

### Pool capacity is a cap, connections open lazily

`DbConfig::pool_max_size` (default 50) caps concurrent connections, connections are created on
checkout, so a sequential caller holds about one. Idle time, life time, keepalive and checkout
timeout stay fixed until a case needs them.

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

### `#[derive(Entity)]` attributes

```text
#[table(name = "table_name")]     // on the struct
#[primary_key(auto_increment)]    // excluded from INSERT, must be `Option<i64>`, only one allowed
#[primary_key]                    // assigned pk, included in INSERT
#[column(name = "column_name")]
```

It also generates a `FIELD_<NAME>` const per column.

### `#[derive(FromRow)]` maps raw sql rows, columns are explicit

`Entity` maps a table, `FromRow` maps a query result (a view) for `database::select`; it has no
table, so it cannot be used with `repository`. Every field requires `#[column(name)]`, as on
`Entity`, explicit over field name convention. No tuple `FromRow`: it would conflict with the
blanket single column impl over `FromSqlOwned`.
