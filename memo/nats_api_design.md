# NATS api design (removed)

Status: removed 2026-12-16. Last commit with the code: `b201fed`.

`#[nats_api]` wrapped core NATS request/reply as an rpc api, the same shape as `#[api]` for http. This
is what it was, why it was removed, and what is worth keeping for the next design.

Where it lived at `b201fed`:

| what | path |
|---|---|
| macro | `lib/framework_macro/src/nats_api.rs` |
| runtime (`Service`, `ServiceClient`, `ServiceConfig`) | `lib/framework_nats/src/service.rs` |
| spec | `spec/nats_api.md`, service sections of `spec/nats.md` |
| e2e tests | `test/nats_test/tests/service_test.rs`, `service_shutdown_test.rs`, `service_drain_test.rs` |
| benchmark | `benchmark/nats_api_test_server`, `benchmark/nats_api_test_client`, `spec/benchmark/nats_api_server.md` |

```bash
git show b201fed:lib/framework_nats/src/service.rs
```

## Why removed

- Over encapsulated. The framework already has an rpc api, `#[api]` over http. A second one over NATS
  repeats the whole stack (trait macro, generated client, service definition, validation, error reply,
  benchmark) for the same call semantics on another transport.
- It hides messaging behind a method call. A trait method reads as a local call, but underneath is a
  queue group, a client side buffer with no flow control, a 10 s connection level timeout, and
  no redelivery. The overload plan ([`plan/nats_api_deadline.md`](plan/nats_api_deadline.md)) was rebuilding
  http semantics (deadline, 503, retry) on top of it.
- Direction instead: keep messaging in messaging style. A subject carries both types,
  `Subject<Request, Response>`, and the handler registered on a consumer returns the response, which is
  published to the reply subject. No trait, no generated client, the caller requests on the subject.

## What it was

```rust
#[nats_api]
pub trait UserService {
    #[subject = "api.user.get"]
    async fn get(&self, request: GetUserRequest) -> Result<GetUserResponse, Exception>;
}

let service = UserService::service(nats_client.clone(), Arc::new(UserServiceImpl), ServiceConfig::default());
system.add_metrics(service.metrics());
system.add_api(service.api());
system.start_service(|token| service.start(token));

let client = UserServiceClient::new(nats_client);
```

One trait generated three things:

- server: a provided `service(nats_client, Arc<Self>, ServiceConfig) -> Service`, one handler per method.
- client: `{Trait}Client`, implementing the same trait by `ServiceClient::__request`.
- definition: `service_definition`, listed in `GET /_sys/api` as `protocol: nats` with `subject`
  (`Endpoint::Nats`; the `Endpoint` enum and `protocol` field are removed too, an operation is http only).

Method rules, checked at expansion: `async fn(&self [, request: Req]) -> Result<Res, Exception>`,
`#[subject = "..."]` required, `service` / `service_definition` reserved. `Req` must implement `Validator`
and was validated before the method, `Req` / `Res` must implement `ApiType`.

### Wire

- Request: json payload, headers `client` (app name) and `ref_id` (caller action id).
- Reply: json payload. An exception is `ErrorResponse {severity, code, message}` with header
  `msg_type: error`; the client rebuilt the exception with the same severity and code.
- `()` request or response is an empty payload, by a `TypeId` check, so both sides had one code path.
- Client errors: `NATS_NO_RESPONDERS`, `NATS_TIMEOUT` (async-nats request timeout, 10 s per connection).
- Server action: `kind = "nats"`, context `subject`, `client`, `fn`; stats `nats_request_bytes`,
  `nats_response_bytes`. Client: span `nats`, stats `nats_write_bytes`, `nats_read_bytes`.

### Runtime

- Each subject is its own queue group (group name = subject), so instances load balance.
- `max_concurrency` semaphore (default 100), one `TaskExecutor` per service, task name = subject.
- Metric `active_service_handlers`, peak in-flight handlers per service.

## Findings worth keeping

These hold for any request/reply on core NATS, so they apply to a `Subject<Request, Response>` handler too.

- **No flow control.** A saturated service stops reading, the server keeps delivering, and requests
  wait in the async-nats subscription buffer (65,536 per subscription), not in the broker. Queue groups
  pick a member at random, not by load, so a busy instance keeps its share.
- **Take the permit before reading the next message**, each wait raced against shutdown. Taking the
  message first and waiting for the permit unraced let stuck handlers hang shutdown forever.
- **Shutdown must drain, not drop.** Drain the subscription so new requests go to other members, and
  handle what was already delivered (core NATS never redelivers) without permits, then give in-flight
  handlers 30 s. Dropping the subscription instead, in a rolling release under saturation, failed 800 of
  9000 requests, each only after the full 10 s timeout; draining failed none.
- **Capping the buffer does not help** (`ConnectOptions::subscription_capacity`): async-nats drops
  silently when full, so the caller still waits the full timeout, and the cap is per client, shared with
  JetStream batch and reply inboxes.
- **Dead work under saturation.** A request that waited longer than the caller's timeout is still
  handled and its reply goes nowhere. The idea was an absolute `deadline` header, fast reject when
  saturated and client retry by error, see [`plan/nats_api_deadline.md`](plan/nats_api_deadline.md).
- **`HeaderName` consts.** async-nats turns a `&str` key into a new `HeaderName` on every `get` /
  `insert`. Still used by the consumers.
- **Decode the payload to text once**, the lossy utf-8 view logged is the one parsed. Still used by the
  consumers.
- **Readiness is the absence of `NoResponders`**, there is no health endpoint; tests and the benchmark
  client retried on it.

Macro decisions, same as `#[api]`:

- `fn` context name depends on `type_name::<Self>()`, known only at monomorphization, so it was formatted
  once per handler and leaked to `&'static str` (bounded: one small string per handler at startup).
- The client logged `call nats api, fn=...` by `log!`, not `context!`: one action can make many calls.
- The handler was `Fn(Req) -> Fut`, stored in an `Arc`; the closure cloned the service `Arc` into each
  future, the handler itself was never cloned per request.

## Benchmark

`remote.sh <run|profile> nats_api`, a closed loop client on the generated client against a server with
only the service wired, scenarios `get` (one scalar) and `post` (array sized by `--values`).

- One connection, `--concurrency` was outstanding requests on it.
- `max_concurrency` raised to 4096, otherwise a run measures the semaphore.
- The broker ran on the server host and shared its cores, so numbers were not comparable to http.
- Results it produced are kept in the specs they changed: `&'static str` task names
  ([`task_executor.md`](../spec/task_executor.md)), log line bytes ([`action_log.md`](../spec/action_log.md)).

## For the next design

- `Subject<T>` exists in `framework_nats`; a second type parameter for the response is the natural
  extension, with the handler return type checked against it.
- Open: whether request/reply handlers go on core NATS subscriptions (as here) or share the JetStream
  `Consumer`; the two have different delivery, ack and shutdown rules, see [`nats.md`](../spec/nats.md).
- Open: error reply format, and whether the caller side is a plain `request(&subject, &message)`.
- Open: how a subject with a response is listed in `GET /_sys/api`, likely under `consumes` with a
  response type rather than as a service.
