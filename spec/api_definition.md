# API definition

Code: [`framework/src/api.rs`](../lib/framework/src/api.rs) (`ApiDefinition`),
[`framework/src/api/`](../lib/framework/src/api) (`definition.rs` the json model, `registry.rs` collects the types,
`api_type.rs` the `ApiType` trait and framework impls), [`framework/src/system.rs`](../lib/framework/src/system.rs),
[`framework_macro/src/api_type.rs`](../lib/framework_macro/src/api_type.rs),
[`framework/src/system/diagnostic.rs`](../lib/framework/src/system/diagnostic.rs) ·
siblings: [`http_server_api.md`](http_server_api.md), [`validate.md`](validate.md)

## Purpose

Structured metadata of what a running app supports, for an agent or dev to explore it: the services it hosts
with their operations and types, and the messages it consumes. Enough to generate a client stub or to compare
two versions of a service.

How apps relate (who calls which operation, who publishes which message) is not here: it is only known at the
call sites, and is planned as static analysis, see [`memo/plan/arch_analysis.md`](../memo/plan/arch_analysis.md).

## Behaviour

`GET /_sys/api` on the sys server (started by `System`, loopback only as all `/_sys/` routes) returns
`ApiDefinition` as json, `{app, services, consumes, jobs, types}`:

- a service is one `#[api]` trait, an operation is one method: its name, http `method` and
  `path`, request and response type.
  `request` is null for a method without request param, `response` is null for `Result<(), Exception>`.
- a consume is one topic the app has a handler for: its `topic` (a nats subject is one) and the message type.
  No protocol: an app consumes from one queue product, so the name alone identifies it.
  A topic has one handler in the app, also across consumers, asserted by `add_consumer` as `start_*_consumer` adds the api: a
  panic there ends the app, one in the task of a consumer only that task.
- a job is one job of the scheduler: its name and trigger (`fixed_rate` with `interval_secs`, or `daily` with
  `time` and `timezone`), `PUT /_sys/job/trigger` runs it by name.
- a type is a struct with fields or an enum with values, referenced by name; a type ref is one of `primitive`
  (the rust type name, e.g. `i32`, `String`, `Uuid`, `DateTime`), `option`, `list`, `tuple` (json array, one type per position), `map` (string keys) or `ref`.
- a field has its validation `constraints` (`not_blank`, `min` / `max` from `#[range]`, `min_length` /
  `max_length` from `#[length]`), read from the same attributes `#[derive(Validate)]` uses.
- services, operations, consumes, jobs and types are sorted, so two outputs can be diffed.

The app writes no definition, it is read from the objects the app builds, each exposes `api()` and the app
adds it through `System::add_api`, as it adds metrics through `add_metrics`:

- `add_api(router.api())`: the `#[api]` services routed on the app router, done by `start_http_server`.
- `add_api(scheduler.api())`: the jobs. Its trigger route goes to the sys server by
  `add_sys_routes(scheduler.routes(state))`. `start_scheduler` takes `Arc<S>` and registers both. Scheduled and manually triggered jobs
  use the same `async fn(&S, JobContext) -> Result<(), Exception>` signature. Each spawned job owns
  a state handle and borrows the state for its invocation.
- `add_api(consumer.api())`: the topics / subjects of the handlers of a kafka `MessageConsumer`, nats `Consumer`
  or `BatchConsumer`, done by `start_kafka_consumer` / `start_nats_consumer` / `start_nats_batch_consumer`.
- `add_sys_routes(router)`: the app's internal ops routes go on the sys server too. An `#[api]` service routed
  there (e.g. `OperationWebService` under `/_sys/ops/`) is internal and not listed.

## Design decisions

### the app chooses what to list

`System` starts anything by `start_service(|token| x.start(.., token))` and knows nothing of what it starts:
a consumer wired by hand takes up to three explicit lines in `main`.

```rust
system.add_metrics(consumer.metrics());
system.add_api(consumer.api());
system.start_service(|token| consumer.start(state, token));
```

So an app can leave out what it does not want listed, e.g. an internal consumer, and a feature crate defines its
own api and metrics without a trait or a start method in the framework. The cost: what starts without `add_api`
is silently missing from `GET /_sys/api`.

`start_http_server(server, router)` and `start_scheduler(scheduler, state)` are shortcuts for the two the
framework crate owns, they only call `add_metrics` / `add_api` / `add_sys_routes` / `start_service`, so the
common call site is one line and a scheduler can not miss its trigger route. A specialized case still wires by
hand with `start_service`, e.g. a server on its own listener or one not listed.

Feature crates give the same shortcut by an extension trait they own, implemented for `System<Running>` over
the same public methods: `SystemKafkaExt::start_kafka_consumer(consumer, state)`,
`SystemNatsExt::start_nats_consumer` / `start_nats_batch_consumer`. The framework crate still carries no trait
and knows no consumer, and a consumer not to be listed is still wired by hand.

Rejected: `start_consumer` / `start_api_service` over `ApiConsumer` / `ApiService` traits, for what lives in
feature crates. Nothing could be forgotten, but nothing could be left out either, and the framework carried a
trait per kind of object.

A registry declared in `main` before config is loaded, printed by `<app> meta` without starting the app, was
built first and dropped: it took a typestate on consumers, connections moved from `new` to `start` and startup
checks of declared against started to make the declaration trustworthy, and it still could not see client calls.

### the order of `start_*` is free

`/_sys/api` is serialized on each request from the definition `System` holds. The sys server is always started,
by `System::run`, with the diagnostic routes, `/_sys/api` and what was added until then: the scheduler adds its
route whenever it starts, and the app has no router to carry from the scheduler to the sys server. Its cost is
one idle listener, so there is no switch for it, and the address is fixed at `127.0.0.1:8081` so ops tooling
knows where it is. If the port is taken, by another process of the host in dev (an example beside the app), `run`
prints a warning and the process runs without a sys server.

### `ApiType` is required for every api request, response and consumed message

`#[api]` generates `service_definition` for every trait, and a handler can only be registered for a
message type with `ApiType`. So request, response, message and their fields must implement `ApiType`, by
`#[derive(ApiType)]` or as a framework primitive / container. The definition is complete by construction: an
api can not be left out of it, same as a request can not skip `Validator`.

### the definition is the wire format, not the rust shape

- `#[serde(rename = "..")]` on a field or variant is applied, `#[serde(skip)]` omits it.
- serde attributes which change the shape but are not modeled are rejected at expansion time:
  `rename_all`, `tag`, `untagged`, `transparent`, `flatten`, `with`, `skip_serializing`, `skip_deserializing`, `other`.
- only structs with named fields and enums of unit variants, no generic types.

### type names are unique within an app

Types are referenced by simple name. Two rust types with the same simple name in one app panic when the second
one is added, at startup, rather than emitting module qualified names which would leak crate layout into client
stubs. Two services with the same trait name panic the same way.

## Not covered

- hand written routes (no `#[api]` trait), e.g. the `log_collector` event endpoint.
- what the app publishes and which apis it calls, see [`memo/plan/arch_analysis.md`](../memo/plan/arch_analysis.md).
