# HTTP server

Code: [`web`](../lib/framework/src/web) · siblings:
[`http_server_api.md`](http_server_api.md), [`action_log.md`](action_log.md),
[`metrics.md`](metrics.md), [`test/http.md`](test/http.md)

Built directly on `hyper` + `hyper-util`, without axum / tower (replaced axum, which brought dynamic
extractors, per request handler clones and a tower middleware stack the framework didn't need).

## Startup

- `start` binds the configured address and serves the router.
- `start_with_listener` takes ownership of an already-bound Tokio `TcpListener`; the configured
  bind address is ignored. Callers can bind port `0`, read the assigned address, and pass the same
  listener without releasing the port.
- Startup logging reports the actual bound address, including the assigned port.

## Shutdown

- Cancellation waits for `shutdown_delay` (default zero) before stopping acceptance and starting
  graceful drain. This is a delay for load-balancer propagation, not a drain timeout.
- Requests are served as usual during the delay, new connections included, and connections stay open. The
  delay only covers endpoint removal lag (kube-proxy / NEG), when new connections are still routed here;
  without it they are refused, and a failed connect is not retried for non-idempotent requests. No `503`:
  it would fail requests the load balancer still routes here.
- `/health-check` continues to return `200`.
  Load-balancer removal must be initiated externally; this endpoint does not signal readiness changes.
- After the delay, the server stops accepting new connections and gracefully drains existing ones: GOAWAY
  on HTTP/2 (in-flight streams complete, the client reconnects to another instance, see
  [http client](http_client.md)), HTTP/1.1 closes after the response in flight, or right away if idle.
  Connections are not moved earlier during the delay (no close per request): GOAWAY at drain is as graceful,
  only an idle HTTP/1.1 keep-alive connection can lose a request sent the instant it closes, and by then the
  load balancer has deregistered the instance.
  There is no drain deadline; an unfinished handler or response stream can prevent shutdown completing.
  Handlers whose client is gone are waited for as well.
- SSE streams are closed when acceptance stops, see [SSE](#sse); like any response, a client not reading
  (h2 flow control) can still hold the drain.

## Request lifetime

- A started handler runs to completion even if the client disconnects (connection closed or h2 stream
  reset), as in blocking java web servers. Hyper drops the service future then, which would stop the handler
  at any await and leave work across systems half done (e.g. committed to the db, message not published), with
  no action logged. So the `http` action runs in its own task, the response is dropped if nobody waits for it.
  Exceptions: reading a request body the client didn't finish fails with `BAD_REQUEST`, SSE closures are
  dropped on disconnect, see [SSE](#sse).
- The cost is that abandoned requests keep their resources: nothing here limits running handlers, h2 max
  concurrent streams doesn't count reset ones. Timeouts of the db / http clients bound them. A killed process
  still leaves half done work, this is not a replacement for idempotency.
- The HTTP action and active-request counter cover routing and handler execution until a response
  is returned, including request body reads performed by the handler.
- Response body transmission and file downloads are outside that lifetime. Streaming failures are not
  captured by the completed HTTP action.
- `active_http_requests` is the peak concurrent handler count since the previous collection,
  excluding `/health-check`; it is not a count of open connections or active response streams.
- HTTP action `elapsed` measures response construction, not completion of delivery to the client.
- The per-request future is not boxed: hyper spawns it per h2 stream and moves it by value several times, but
  the large part, the action, is already in its own task. Boxing it measured slower.
  Profile: `report/2026-10-09_http_perf`.

## Protocol

- HTTP/1.1 and h2c share one port: `hyper_util::server::conn::auto` reads the connection preface and
  serves h2 when the client sends the h2 preface (prior knowledge), otherwise HTTP/1.1.
- `Upgrade: h2c` is not supported (deprecated by RFC 9113), such a client stays on HTTP/1.1.
- No TLS, it runs behind a load balancer.
- Both protocols get a `TokioTimer`, enabling hyper's default 30s HTTP/1.1 header read timeout.
- Protocol detection (reading the h2 preface) has no timeout: an idle or partial preface connection
  stays open. Expected deployment is behind an L7 load balancer (GCP HTTP(S) LB / ALB / GKE ingress),
  which terminates client connections and only forwards complete requests, so slow / idle clients
  never reach the server. Not safe behind an L4 passthrough LB or with the port exposed directly.
- `204` / `304` responses never send a body or `content-length` (hyper's h2 server would send them).

## Routing

- Static paths: exact match on `HashMap<&'static str, Vec<(Method, Route)>>`, then prefix routes
  (longest first). No path parameters, no extractors.
- `prefix(method, prefix, handler)` covers paths with a variable tail (e.g. `/event/{app}`),
  the handler reads the tail from `request.path()`; `dir` is a GET prefix route.
- Unknown path `404`, known path with other method `405` without `Allow` (mostly vulnerability scans, don't
  hint available methods), both empty bodies, still logged as `http` actions without `path` / `fn`.
- HEAD falls back to the GET handler. The server drops the body of HEAD responses and keeps
  `content-length`, because hyper's h2 server still sends it and h2 clients reset the stream.
- Duplicate routes panic at registration (fail fast on startup).

## Controller

`async fn(state: &S, request: Request) -> Result<Response, Exception>`

- One fixed signature instead of dynamic extractors: easier to read, no per-request handler
  clone. `Result` allows `?` on request parsing.
- `Router` has no state type: `Router::state(Arc<S>)` returns an empty `StateRouter<S>`,
  handlers registered on it (`.route(Method::GET, ..)`, no per-method shortcuts so routes line up for review) are bound to that state, `into()` converts back to `Router`. Plain
  builder calls instead of a closure, easier to read at the call site. Routers built with different states
  are `merge`d into one (`merge` takes `impl Into<Router>`), the server and module fns only deal with `Router`;
  `dir` / `file` need no state, they are on `Router`. One state per `StateRouter` and `merge` as the only way to
  combine, so a router never holds routes outside its own state and interceptors.
- The request task owns the shared routes. Controller and interceptor futures are `Send` and borrow
  state for the duration of dispatch, including across awaits. State is shared across workers
  (`S: Send + Sync + 'static`). SSE producers and spawned tasks own the fields they need after dispatch.
- `Err` is logged with the action and mapped to `ErrorResponse` JSON
  (`BAD_REQUEST` / `VALIDATION_ERROR` 400, `NOT_FOUND` 404, `FORBIDDEN` 403, else 500).
- A panic in a controller is caught, logged as `handler panicked` error and returned as 500, so the
  action is still logged and an HTTP/1.1 connection is not dropped. Only panics while polling are caught:
  handlers are async fn / async closures, invoking one only creates the future, so the handler future is
  passed in directly instead of wrapped in another async block (smaller future).
- `fn` context is `type_name_of_val(&handler)`, a `&'static str` taken at registration; `#[api]` passes
  its own name, see [`http_server_api.md`](http_server_api.md).

## Interceptor

`async fn(state: &S, request: Request, next: Next<'_>) -> Result<Response, Exception>`, registered with
`StateRouter::intercept`, for cross cutting concerns of a group of routes (login, session).

- Scoped to one `StateRouter`: it needs the same state as the handlers, and without annotations there is no
  per route metadata to select on. Routes with different requirements go to different routers (public /
  logged in), then `merge`. Per route rules (a permission) are plain calls in the handler.
- Around style: `next.run(request)` proceeds to the following interceptors (registration order) then the
  handler, returning without it short circuits, code after it sees the response. An `Err` propagates like a
  handler error.
- Applies to every route registered on the `StateRouter`, before or after `intercept`, so ordering can't
  leave a route unprotected and `#[api]` `route(service).intercept(..)` chains. Interceptors are bound when the
  `StateRouter` converts to `Router`, so duplicate routes of one `StateRouter` panic there.
- `Next` borrows the rest of the chain and is consumed by `run`. Each interceptor entered costs
  one boxed future. Dispatch borrows both the chain and state without cloning their handles.
- An interceptor passes data to the handler by scoping an app defined `tokio::task_local!` around
  `next.run(request)`, the only way for both plain handlers and `#[api]` methods; `Request` has no extensions.
  Post processing that reads the value back (a session writing `Set-Cookie`) goes inside the scope.
- Unmatched requests (`404` / `405`) have no interceptors. `#[api]` `route` returns a `StateRouter`,
  see [`http_server_api.md`](http_server_api.md#behaviour).

## Request / Response

- `Request` wraps `http::request::Parts` and the hyper body, exposing shortcuts: `path`, `query_string`,
  `header`, `cookie` (percent decoded, across multiple cookie headers as h2 splits them), `client_ip`
  (`x-forwarded-for` within `max_forwarded_ips` hops, else peer address), `user_agent`, `query::<T>()`,
  `body()`, `text()`, `json::<T>()`.
- Body is read once, bounded by `max_body_size` (default 2MB); exceeding it or invalid input is a
  `BAD_REQUEST` warning. `text` / `json` / `query` log the input.
- `json::<T>()` rejects user input containing NUL (`\u0000`): postgres rejects it and it truncates C strings.
  serde_json already rejects lone surrogates and invalid utf-8. `json::from_json` stays lenient, it is for trusted
  payloads (api client, kafka / nats).

## Forwarded headers / client IP

- `process` logs the request headers, then `Request::parse` validates headers and parses `client_ip`, so a rejected
  request still has its headers in the action log; failures are `BAD_REQUEST`, the handler is not called.
- `host`, `x-forwarded-for` and `x-forwarded-proto` must appear at most once. Proxies append to the existing
  header, a client can send a second one so the value read is not the one the proxy appended.
- `client_ip` (`IpAddr`) takes the `x-forwarded-for` node `max_forwarded_ips` hops from the right (`ip` or
  `ipv4:port`), parsed as a standard IP literal (no scope id, no legacy ipv4 forms like `1.2` / `010.1.1.1`).
  Strict: an invalid node is `BAD_REQUEST`, no fallback. Absent / blank `x-forwarded-for` or
  `max_forwarded_ips = 0` uses the peer address. Never resolves DNS.
- `client_ip` is for logging / business use only, never for access control.
- `/_sys/` is reserved for operation endpoints, the underscore keeps it from colliding with app paths (`PUT /_sys/job/trigger`, `GET /_sys/action` see
  [action_inflight.md](action_inflight.md), `GET /_sys/thread` see [thread_dump.md](thread_dump.md), `GET /_sys/stats` see [metrics.md](metrics.md), `GET /_sys/runtime` see [runtime.md](runtime.md), `GET /_sys/api` see [api_definition.md](api_definition.md)). They
  have no access control of their own: `System` always serves them from a second `HttpServer` bound to loopback
  (`127.0.0.1:8081`), never merged into the app router. Isolation is the listener, not a per request check,
  so nothing depends on peer address or `x-forwarded-for` and the app server pays nothing. Operation calls
  come from the same host or `kubectl port-forward`, which connects inside the pod network namespace; other
  pods and the ingress cannot reach the port. Anything else on loopback can (a sidecar in the same pod).
  App operation endpoints (`/operation/..`, e.g. a manual migration, plain routes or `#[api]`) go on the same
  server, added by `System::add_sys_routes` (it binds in `System::run`, see [api_definition.md](api_definition.md)); keeping them off the app router is the app's job, and an `#[api]`
  service there is internal and not listed by `/_sys/api`.
- `HttpServer` panics at start if its router has a route under `/_sys/` and the listener is not loopback, so
  a sys route merged into the app router fails at boot, not per request. Chosen over a separate router type
  and start method: one `Router` / `HttpServer::start` api, and apps add their own routes to the sys server.
- `Response` constructors: `empty()` (204), `json(&T)` (logs body and `response_content_length`), `text`,
  `html`, `bytes(body, content_type)`, with `status(..)` / `header(..)` builders.
- The response body enum implements `http_body::Body`. `Empty` and `Full(Bytes)` need no additional box.
  File streams and SSE bodies each use a box to keep ordinary responses small. Diagnostic dumps use
  an internal chunk iterator. Empty, full and file bodies report exact sizes so hyper sets `content-length`.

## SSE

A regular controller returns `Response::sse(|channel| async move { .. })`, the closure streams events.

- The controller runs in the `http` action (`200`, `text/event-stream`, `cache-control: no-cache`,
  no `content-length`, chunked on HTTP/1.1), then the closure runs in a spawned task as the `sse` action with
  `ref_id` of the `http` action, the same `path` / `fn` context, its own logs, and `sse_write_events` /
  `sse_write_bytes` (queued events). Its `elapsed` is the stream duration.
- The body stores a one-shot callback to spawn the task. The task creates and polls the concrete handler
  future inside the `sse` action, avoiding a separate future box and dynamic dispatch on each poll.
- Rejecting a request (auth, validation) is the controller returning `Err` before `Response::sse`, a normal
  error response, which also stops `EventSource` reconnecting; `Response::empty()` (`204`) as well. Headers are
  sent right away, after that an `Err` / panic in the closure only ends the stream (logged with the `sse` action,
  the client reconnects).
- The closure starts after the `http` action, never for HEAD (the body is dropped). Its lifetime is the stream
  lifetime: the stream ends when it returns (after queued events, channel clones kept elsewhere don't hold it)
  or when every channel is dropped, and the closure future is dropped when the stream closes (client
  disconnected or shutdown), so cleanup belongs in `Drop`. Not counted in `active_http_requests`,
  `active_sse_streams` is the peak open stream count.
- SSE data is not critical by design convention: no delivery guarantee, no replay; on reconnect the controller
  reads `last-event-id` and the closure decides what to resend.
- Bounded buffer (16 events, counts events not bytes, limit payload size in the app): `send` waits for space,
  `try_send` fails when full (broadcast without waiting on a slow client). Both return `false` once the stream
  is closed. An event is encoded and logged as `[sse]` in the sender's action only once the buffer accepts it,
  accepted is not delivered.
- `web::Event { id, event_type, data }` is shared with the http client `EventSource`, plain public fields,
  `Event::new(data)` / `Event::json`. Encoded as `id:`, `event:`, then one `data:` line per CR / LF / CRLF
  line, a trailing line break keeps a trailing empty `data:` line so the client gets the same text back;
  sending panics on line breaks in `id` / `event_type` (programmer supplied values).
- `:` comment keepalive after 15s without an event, below common LB idle timeouts. GCP HTTP(S) LB backend
  timeout caps the whole response duration, it has to be raised for long streams, clients reconnect.
- Shutdown: when acceptance stops, closures are dropped right away, every stream discards queued events, sends
  `retry: <1000..5000ms random>` to spread reconnects and ends. The last two need the transport to progress:
  best effort, a stalled client can hold the drain like any unread response (no drain deadline).

## Static files

`Router::dir(prefix, root)` and `Router::file(path, file)`, GET / HEAD only.

Local / dev use only, prod static files are served by CDN, so it stays minimal.

- The path is denied (`404`), not normalized, if after percent decoding any segment is empty or starts with
  `.` (`.`, `..`, hidden files like `.env` / `.git`), or it contains `\` / nul, or is invalid utf-8; a path
  ending with `/` serves `index.html`. Symlinks are followed. Only regular files are served.
- Open and stat run in one `spawn_blocking` call, the file is streamed in 64KB chunks, limited to the stat
  length so a growing file can't exceed `content-length`.
- No conditional requests (`Last-Modified` / `ETag` / `304`), no range requests, no precompressed variants,
  content type from a small extension table.
- Missing files are `NOT_FOUND` warnings with the request path, never the file system path.
