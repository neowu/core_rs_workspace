# HTTP client

Code: [`lib/framework/src/http.rs`](../lib/framework/src/http.rs),
[`http/dns.rs`](../lib/framework/src/http/dns.rs) · also used by:
[clickhouse](clickhouse.md)

## Transport

Built directly on `hyper::client::conn` (no reqwest / tower), TLS via `tokio-rustls` (aws-lc-rs).

- `HttpClient` is not `Clone`; it owns its pool, share it via `Arc<HttpClient>` (e.g. `#[api]` clients take one).
- Connection pool keyed by scheme and authority, case insensitive. HTTP/1 connections go back to the pool only after
  the response body is fully read; an SSE connection is never pooled and closes when the stream ends.
  One HTTP/2 connection is shared by all concurrent requests to the same key: it stays in the pool
  while in use (checkout clones it), so a concurrent request never finds the pool empty in between
  and opens another one. Concurrent requests on an empty pool still each connect; only the newest
  connection stays in the pool, the others close once their request completes.
- Idle connections expire after `pool_idle_timeout`, 90s by default (same as reqwest); set it shorter than the
  keep alive timeout of the server, a request sent while the server closes the connection fails; closed ones are dropped on checkout/release.
  At most 32 idle connections per key, the oldest is evicted, to bound sockets kept after an HTTP/1 burst.
  No background sweep: idle connections of a key that is no longer used stay until the peer closes them.
- TCP keepalive and user timeout of `framework::tcp`, reasoning in [`postgres.md`](postgres.md): a connection
  silently dropped by a LB / NAT, or a server that is gone, closes the socket in about 30s, idle or during a request,
  instead of hanging until `timeout`.
- A request on a pooled connection that the peer closed before it was sent (`is_canceled`) is
  resent on the next pooled connection, independent of `RetryConfig`; once the pool is empty a new
  connection is dialed, and a failure on it is not resent but left to `RetryConfig`. A `503` that is
  retried is dropped with its connection, without reading the body: the next connection may reach another
  instance, and a slow error body must not delay the retry. The last one is returned with its body.
- `RetryConfig` (`max_attempts`, `interval` multiplied by the attempt): `503` is retried for any method,
  taken as the server or a proxy refusing the request before processing it; so is a request that failed
  before it was written to a connection (dns, connect, tls / h2 handshake, or timeout while connecting), e.g.
  connection refused by an instance that stopped accepting while still routed to; a request that failed after
  that (timeout, reset, response body truncated or stalled) only for idempotent methods, the server may have executed it. A handler that returns `503` after committing a write gets
  that write repeated by a retried POST, so it must not use `503` for such failures. Default is 1 attempt
  (no retry), `internal_only()` is 3; `#[api]` clients retry as their `HttpClient` is configured.
- A pooled HTTP/2 connection that received GOAWAY (e.g. our server draining on
  [shutdown](http_server.md#shutdown)) cancels the next request before it is sent, which is resent on a
  new connection as above; requests in flight complete. A request racing with the GOAWAY can still fail
  with an HTTP/2 error, which is not resent.
- Protocol: https negotiates `h2` / `http/1.1` via ALPN; plain http uses h2c only with
  `prefer_http2`, otherwise HTTP/1.
- Certs: platform verifier (`rustls-platform-verifier`) by default; `accept_certs` trusts only the
  given certs, `PemObject` is re-exported to parse them from pem; `accept_invalid_cert` skips verification.
- `connect_timeout` (default 5s) covers dns, tcp connect and the tls / h2 handshake of a new connection, within `timeout`.
  An address that is gone may not refuse, e.g. the ip of a deleted pod, and would take all of `timeout`, 10 minutes for
  [clickhouse](clickhouse.md). Nothing was sent yet, so it is retried for any method if `RetryConfig` allows. All
  resolved addresses share it, one that never answers leaves no time for the next. The h2 handshake completes without
  an answer of the server, a silent h2c server is a `timeout` after the request was sent.
- `timeout` is per attempt of `execute`: connect, request and reading the body; retries and their backoff come on top.
  For `sse` it only covers until response headers. The body of a non-SSE response is read only for logging, within
  another `timeout`, the error is always `invalid sse response` with status and content type.
- No redirects, no proxy env vars, no decompression; urls must be valid `http::Uri` (already encoded),
  an explicit port must be a valid u16 (`http::Uri` doesn't check it); userinfo (`user:pass@host`) is
  rejected, it is forbidden in `Host` / `:authority` and would leak into logs, use the `Authorization`
  header instead, and the error doesn't include the url; the url is parsed in
  `HttpRequest::new`, which returns an error for an invalid url, so it fails before sending.
- `HttpRequest.headers` is public for raw values (repeated or non-UTF-8); `header()` is the validated
  shortcut that replaces. `body(body, content_type)` takes a `String` or bytes, and a `HeaderValue`; a body of
  `APPLICATION_OCTET_STREAM` is binary and is not logged. The common content types
  (`APPLICATION_JSON`, `APPLICATION_OCTET_STREAM`, `TEXT_PLAIN`, `TEXT_HTML`, `TEXT_EVENT_STREAM`) are consts in `http`, shared by the
  client and the web server.
- `HttpResponse.headers` is the response `HeaderMap` as received: repeated headers (e.g. `set-cookie`)
  are kept, and a non-UTF-8 header value doesn't fail the request.
- `HttpResponse.body` is the raw `Bytes`, binary safe; `text()` fails if it's not UTF-8. `#[api]`
  clients read it lossily so a non-UTF-8 error body still reports the status.

## SSE

`sse` returns `EventSource`, a stream of `web::Event` (shared with the server), parsed per the WHATWG
event stream format so it reads any server, not only ours:

- Lines end with CRLF / LF / CR (also split across chunks); `field:value`, one optional leading space
  stripped; `:` lines are comments (keepalive); unknown fields are ignored.
- `retry` (digits only, else ignored) is kept as `EventSource::retry()`, the reconnect delay the server
  asks for, e.g. the jittered frame our server sends on shutdown; the caller decides whether to use it.
- `data` lines are joined with `\n`, an event is dispatched on a blank line, none if there was no `data`
  line; an incomplete event at the end of the stream is discarded.
- `event_type` resets per event; `id` is the last event id, it persists across events (an empty `id`
  clears it), the value to send as `last-event-id` on reconnect. No auto reconnect.

## Fallback DNS cache

`HttpClientConfig::enable_fallback_dns_cache` (default off) resolves through
`FallbackDnsResolver` instead of the system resolver:

- Every connect still resolves through DNS (`getaddrinfo`, same as the default resolver) and
  remembers the result per host.
- Only when the lookup fails are the last good addrs reused, with a `DNS_RESOLVE_FAILED` warning.
  A successful lookup always replaces them, so an IP change is picked up as soon as DNS answers.
- Fallback addrs expire 1 hour after the last successful lookup; an expired entry is removed lazily
  when a failed lookup finds it, and the error is returned as is.
- A host never resolved since process start has no fallback; the error is returned as is.
- All resolved addrs are kept (not just the first), so the connector can still try the next addr /
  the other IP family; memory is a few `SocketAddr`s per host.

Motivation: a GKE control-plane upgrade dropped service DNS records for ~14s, and the Cloud Run
resolver cached the NXDOMAIN for the zone's SOA negative TTL (300s), so Cloud Run clients failed
for 5 minutes while the services were up. It is meant for targets with a stable IP (e.g. a GKE
service IP); for a headless service the fallback addrs may be stale pod IPs.

[ClickHouse](clickhouse.md) always turns it on.
