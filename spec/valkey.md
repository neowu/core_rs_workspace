# Valkey design

Code: [`framework_valkey/src/lib.rs`](../lib/framework_valkey/src/lib.rs),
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
`ResourcePool`, the same pool and the same failure handling as `framework_postgres`. It works with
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

A partial reply is parsed again from the start after the next read, there is no incremental parser
state. Replies of the supported commands are one value; revisit for commands returning large
arrays.

`framework_valkey::pipelined` is a prototype of the other choice, linux only and not for apps yet: a few shared
connections, on io_uring, epoll or Tokio. Design, measurements and what is missing:
[`valkey_io_uring.md`](../memo/research/valkey_io_uring.md).

### Keys are `&str`, values are bytes

Values are binary safe `&[u8]` in and `Vec<u8>` out, the caller owns the encoding (json, text,
number). Values are never logged, only the key and expiration.

### A connection without a complete reply is discarded

A connection is broken from the moment a command is written until its reply is fully read. An io
error, timeout, or a call dropped by the caller (its own timeout, `select!`) leaves it broken and it
is dropped at release: the late reply would otherwise be read as the reply of the next command.
Bytes after the reply break it too.

An error reply (`-ERR`, `WRONGTYPE`, ...) fails the call but the connection stays in sync and is
reused, unlike postgres where any error discards.

### A closed idle connection is seen without a round trip

The client owns the socket with no background task, so `is_closed` does a non blocking read:
"no data" is open, end of stream or any data is closed. Tokio tracks readiness, so an open socket
costs no syscall. Pool idle / life time, most recently returned first, eviction at release and
checkout timeout are in [`postgres.md`](postgres.md).

### TCP keepalive and user timeout as postgres

25s idle, 2s interval, 3 retries, `tcp_user_timeout` of 30s: a dead peer closes the socket in about
30s, idle or mid command. Reasoning in [`postgres.md`](postgres.md).

### Config

`ValkeyConfig`: `url` (`valkey://host[:port]`, port defaults to 6379, no credentials), `user`
(default `default`) and `password` (empty skips auth), `client` (connection name, shown by
`CLIENT LIST`), `timeout` per command (default 5s), `pool_max_size` (default 50). Connections open
lazily. `Valkey` is not `Clone`, as `Database`.

### Errors carry `VALKEY_ERROR` and the url

Connect, checkout, io, timeout, protocol and error replies have code `VALKEY_ERROR` and name the
`url`; an error reply adds the server's message.

### Logs and stats

Each call is a `valkey` span (`valkey_count`, `valkey_elapsed`) and adds `valkey_read_keys` (keys
found) or `valkey_write_keys` (keys set or deleted). `valkey.metrics()` reports `active_valkey_conns`,
see [`metrics.md`](metrics.md).
