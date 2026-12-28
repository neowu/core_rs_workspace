# Postgres e2e test

Start `postgres`, then run `cargo test -p postgres_test`. Code: [`test/postgres_test`](../../test/postgres_test).

- Each test drops and recreates its table, then exercises `#[derive(PostgresRow)]` and `repository`
  against it.
- Auto increment id: insert returns the generated id; select, update (including setting a column
  to null) and delete by id.
- Composite id: insert, `insert_ignore` and `upsert` on conflict, update, select and delete by
  both keys, and delete all.
- Transaction: commit persists, rollback and drop discard, commit after a failed statement
  returns error and rolls back, db is usable afterwards.
- Date: timestamp and date columns round trip, including values before the epoch and nullable
  columns; stored text is checked with raw SQL.
- Query result: a struct without `#[table]` maps a raw multi column select by `#[column(name)]`, including a
  column named differently from its field and a null column; a missing column fails with `DB_ERROR`.
- Column types: every type round trips, the server reads each param as the type that was sent, a mismatched type or an
  unexpected null fails, and values and results larger than the read buffer are read.
- Connection, on a pool of one: statements are prepared once, the connection is kept after a constraint violation and
  discarded after any other error, a timed out query is cancelled on the server, one closed by the server or left in
  transaction is not reused, and a wrong password fails.
- Error: connect failure and a failed statement return `DB_ERROR` with the pool url in the message.

The DB contract is specified in [postgres.md](../postgres.md).
