# Valkey design

Code: [`framework_valkey/src/client.rs`](../lib/framework_valkey/src/client.rs),
[`framework_valkey/src/cache.rs`](../lib/framework_valkey/src/cache.rs),
[`framework_valkey/src/connection.rs`](../lib/framework_valkey/src/connection.rs),
[`framework_valkey/src/resp.rs`](../lib/framework_valkey/src/resp.rs),
[`framework/src/pool.rs`](../lib/framework/src/pool.rs) · siblings: [`postgres.md`](postgres.md)

Used as remote cache, web session store and for its data structures. Operations are added as apps
need them, the current set (`get`, `set`, `set_if_absent`, `delete`, `increase`) is there to settle
the design.

## Design decisions

### Own client over a tcp socket, no client library

Valkey GLIDE is a multi language core built for cluster, and the lighter crates bring their own
pooling or multiplexing. The protocol is small, so the client is a socket, a RESP3 codec and
`ResourcePool`, as [`framework_postgres`](postgres.md) is. It works with
any server that speaks RESP3 (valkey, redis 6+).

### Single instance, no cluster

Cluster needs slot hashing, a topology map, redirects, a pool per node and multi key commands split
by slot, more than the rest of the client. Apps run one instance; one that outgrows it is
redesigned first. No TLS yet, the instance is reached inside the VPC.

### RESP3 only

Every connection starts with `HELLO 3`, which also authenticates and names the connection in one
round trip. RESP3 has a null type, so a missing key is not a special length, and typed maps,
booleans and doubles for later commands. A server without RESP3 fails the connect.

Push and attribute replies are rejected as unsupported: the server sends them only after subscribe
or client tracking, which the client never asks for. Pub/sub does not fit a pooled request/reply
connection, and messaging is on nats.

### One command per checkout, request then reply

A call checks out a connection, writes one command and reads one reply. No multiplexing: it would
need a reader task per connection and matching replies to callers, the pool gives the same
concurrency with plain code. Pipelining (write N, read N on one checkout) fits this model and is
not added yet.

### Keys and values are utf-8 strings

Apps only store text (json, text, number), so the api is `&str` in and `ValkeyString` out, which
derefs to `&str`. Every string of a reply is validated once when it is read, one that is not utf-8
fails the call. Values are never logged, only the key and expiration.

### Values are not copied

- Write: only the RESP framing is written to the connection's buffer. The args are sent from where
  they are with a vectored write, so a large value is neither copied nor left in the buffer.
- Read: `ValkeyString` is a slice of the buffer the reply was read into. The buffer is reused by the
  next command if the string is dropped by then, as `Cache` does, so a small read allocates no
  buffer; otherwise the connection takes a new one. Trade off: a small string held for long keeps its 4KB
  buffer alive, convert it to `String`.
- A value not fully in the buffer yet gets an allocation of its exact size and the rest is read
  right into it. Only its part already in the buffer (one read, about 4KB) is copied, and a pooled
  connection never holds on to the memory of its largest value.

Returning `String` was rejected, it needs a copy of every value. Borrowing from the connection was
rejected too, the caller would hold a pooled connection while using the value.

### A connection without a complete reply is discarded

A connection is broken from the moment a command is written until its reply is fully read. An io
error, timeout, or a call dropped by the caller (its own timeout, `select!`) leaves it broken and it
is dropped at release: the late reply would otherwise be read as the reply of the next command.
Bytes after the reply break it too.

An error reply (`-ERR`, `WRONGTYPE`, ...) fails the call but the connection stays in sync and is
reused, unlike postgres where only a constraint violation keeps it.

### A closed idle connection is seen without a round trip

The client owns the socket with no background task, so `is_closed` does a non blocking read:
"no data" is open, end of stream or any data is closed. Tokio tracks readiness, so an open socket
costs no syscall. Pool idle / life time, most recently returned first, eviction at release and
checkout timeout are in [`postgres.md`](postgres.md).

### TCP keepalive and user timeout as postgres

25s idle, 2s interval, 3 retries, `tcp_user_timeout` of 30s: a dead peer closes the socket in about
30s, idle or mid command. Reasoning in [`postgres.md`](postgres.md).

### Connect is retried until the checkout timeout

As [`postgres.md`](postgres.md), it is for the restart or node migration of the single instance. A command that fails on
an open connection is not retried, it may have run (`increase`).

A server that is still loading its data accepts `HELLO` and fails the commands after it with `LOADING`. So a new
connection sends `PING` every 1s until it is loaded, within the same `checkout_timeout`. A server only loads when it
starts, which closes every connection, so checking a new one is enough. It costs a round trip per connection. The
readiness probe should still wait until `PING` replies `PONG`.

### Config

`ValkeyConfig`: `url` (`valkey://host[:port]`, port defaults to 6379, no credentials), `user`
(default `default`) and `password` (empty skips auth), `client` (connection name, shown by
`CLIENT LIST`), `timeout` per command (default 5s), `checkout_timeout` (default 5s, waits for a
permit and connects with retries), `pool_max_size` (default 50). Connections open lazily. `Valkey` is not
`Clone`, as `Database`.

### Errors carry `VALKEY_ERROR` and the url

Connect, checkout, io, timeout, protocol and error replies have code `VALKEY_ERROR` and name the
`url`; an error reply adds the server's message, the others have the cause as source.

### Logs and stats

Each call is a `valkey` span (`valkey_count`, `valkey_elapsed`) and adds `valkey_read_keys` (keys
found) or `valkey_write_keys` (keys set or deleted). `valkey.metrics()` reports `active_valkey_conns`,
see [`metrics.md`](metrics.md).

## Cache

`Cache<T>` keeps values of one type as json under `{name}:{key}` with one expiration: `get` with a
loader, `put` and `evict`. As core-ng `Cache`, without the local store: only valkey, so there is no
store abstraction and nothing to keep in sync between instances.

- It holds no client, each call takes `&Valkey`, as `Topic` with `Producer`. The app state owns the
  client and its caches side by side, no `Arc` is needed, and caches share one pool. Whether the
  caches have a dedicated client is the app's choice. One with a short `checkout_timeout`, e.g. 500ms, runs the loader
  soon when valkey is down, with the default every call waits 5s first. Trade off: with two clients the compiler does
  not tell when the wrong one is passed.
- The loader is a future, polled only on a miss. Its error is returned and nothing is cached.
- A value is validated (`Validator`) after it is read, not when it is written: the loader is
  trusted, what is in valkey can be older than the type or its rules. One that fails to deserialize
  or validate is a miss, logged as warning `INVALID_CACHE_DATA`, and overwritten by the loaded value.
- The cache is complementary: a failure of valkey is logged as warning `CACHE_STORE_FAILED` and never
  fails the caller. `get` runs the loader and does not put the value back, which would likely wait
  for the same timeout. A failed `evict` leaves the old value until it expires, so the expiration
  bounds how stale a value can be.
- Concurrent misses of one key each run the loader, there is no lock per key.
- Each `get` adds `cache_hits` or `cache_misses`, on top of the stats of the `valkey` span.
