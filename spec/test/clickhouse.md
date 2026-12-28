# ClickHouse e2e test

Start `clickhouse`, then run `cargo test -p clickhouse_test`. Code:
[`test/clickhouse_test`](../../test/clickhouse_test).

- Each test drops and recreates its table. Inserts are synchronous, so rows are read back right away.
- Entity: what `#[derive(ClickHouseRow)]` and `#[derive(Enum8)]` generate, by a round trip with an enum, integers at bounds,
  and arrays, and a query result without a table; stored text checked with
  raw SQL; columns in another order, a batch of several compressed blocks, text with quotes and `?` as a
  param, a select into each kind of mismatched type, and the message of each kind of error.
- Decimal: `Decimal64` round trip, positive and negative, and as a param.
- Date: `DateTime64` and `Date` round trip, timezone rendering, and out of range dates rejected.
- Map: `Map` columns of string, string array and `u64` values, including empty maps, and one written from
  a slice of pairs. A repeated key keeps both entries and lookup resolves to the first, which `log_processor` relies on.

Https is not covered: it needs a certificate the platform trusts, and the transport is `HttpClient`.

The ClickHouse contract is specified in [clickhouse.md](../clickhouse.md).
