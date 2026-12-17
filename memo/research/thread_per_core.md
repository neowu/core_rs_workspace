# Thread per core for the HTTP server

2026-12-17 · [Monet](https://github.com/ugoa/monet) · [our HTTP server](../../spec/http_server.md)

Keep the multi-threaded Tokio runtime for our services. Borrowing state during dispatch is useful
on either runtime. The bigger question for thread per core is whether the workload partitions
naturally by connection.

## Two independent choices

| Choice | What it buys |
|---|---|
| Keep each connection and its handlers on one worker | Futures can hold `!Send` data across awaits. Worker-local state can use `Rc`, `Cell` and `RefCell`. |
| Poll child futures inside the lifetime of their owner | A child can borrow from the owner across awaits. Its lifetime ends when it completes or is dropped. |

Monet builds the router and state on each worker. The application factory crosses threads and
requires `Send + Sync + 'static`. The registered state types are still `'static`, but the future
returned by a handler can borrow that state. Tokio's `spawn_local` alone still requires `'static`.
[Server](https://github.com/ugoa/monet/blob/main/monet/src/server.rs) ·
[handler](https://github.com/ugoa/monet/blob/main/monet/src/handler.rs) ·
[spawn_local](https://docs.rs/tokio/latest/tokio/task/fn.spawn_local.html)

## One busy HTTP/2 connection

Both servers use Hyper. The executor determines where the streams run.

- Monet's connection polls its own group of stream futures. While one request waits for the DB,
  another can run. All the handler CPU work on that connection shares one worker. The group also
  gives the connection a way to wait for its streams during drain.
- Our connection task does framing and socket I/O. Hyper submits stream tasks to `TokioExecutor`,
  so ready handlers from the same connection can run in parallel on different workers.

Our internal client normally reuses one h2c connection per host. A busy caller can send hundreds
of concurrent requests and still occupy only one worker under Monet's model. Balancing new
connections cannot redistribute streams on an existing connection.
[Monet HTTP/2 executor](https://github.com/ugoa/monet/blob/main/monet/src/http2.rs) ·
[server.rs](../../lib/framework/src/web/server.rs) · [HTTP client](../../spec/http_client.md)

## Where worker ownership helps

- Local counters, scratch buffers and caches can avoid atomic reference counting and cache-line
  contention. Reusing data on the same CPU may improve locality. The gain depends on the workload.
  Caches and pools created per worker also multiply memory and connection budgets.
- An independent I/O driver per worker limits the impact of a blocking handler. Other workers can
  continue to serve, but every connection on the blocked worker stalls. Our `block_in_place`
  wrapper requires a multi-threaded runtime. See [Tokio behaviour](../../spec/tokio.md).
- State partitioned by key, such as a message partition owned by one worker, is a better fit than
  a global rate limit. Process-wide invariants still need coordination. For example, summing
  worker peaks overstates peak active requests when workers peak at different times.
- A worker runs many interleaved requests. Authentication data belongs to the request. Our
  interceptor can already scope a typed task-local around `next.run(request)` for plain controllers
  and generated APIs. A worker-local current user would mix requests.

## What transfers to our router

The outer stream task owns an `Arc<Shared>` and awaits dispatch. The matched route lives through
that await, so the inner future can borrow the service and the remaining interceptor chain and
still be `Send`. An owned `Arc<S>` parameter requires a strong reference for each invocation.
Borrowing removes that pair of reference-count updates, while dynamic dispatch can still cost
one boxed future per call. An SSE producer or detached task must own whatever it keeps after
dispatch. [Monet middleware](https://github.com/ugoa/monet/blob/main/monet/src/middleware.rs)

To compare schedulers, use the [HTTP benchmark](../../spec/benchmark/http_server.md) with one
connection and then several at the same total stream concurrency. Compare CPU per request, p99
and per-worker utilization for a cheap GET, a CPU-heavy handler and a DB lookup. To isolate the
cost of borrowing, hold the scheduler fixed and vary the number of interceptors.
