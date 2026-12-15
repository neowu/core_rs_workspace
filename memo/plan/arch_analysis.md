# Architecture analysis: service relations from static analysis

Plan (2026-12-11), not started. Part 2 of api metadata; part 1, the runtime `GET /_sys/api`, is in
[`spec/api_definition.md`](../../spec/api_definition.md).

## Goal

One report over a business workspace (all service apps in it) showing how the apps relate:

- which app serves which `#[api]` / `#[nats_api]` service
- which app calls which operation of which service
- which app publishes and which consumes each kafka topic / nats subject

Used for architecture review, and for lint rules on top of it, e.g. "every published message has a consumer",
"service X must not call Y".

## Why not a runtime registry

The first attempt collected an `ApiRegistry` in `main` and printed it by `<app> meta` without starting the app.

- a declaration is a second list beside the code that does the work: a client call or a `send` is only known at
  the call site, declaring a topic says the app may publish, not that it does.
- making the declaration trustworthy cost a lot: `Declared<_>` typestate on consumers, brokers and clients moved
  from `new` to `start`, `System` checks of declared against started, a `meta` subcommand per app.
- client calls could not be covered at all.

## Approach

Extract the facts in `tool/probe`, the rustc driver `cargo lint` already compiles the workspace with, and build
the report in `tool/lint`. The lexer alone is not enough: `client.create(request)` only means "calls
`UserService::create`" once the receiver type is resolved.

Each relation is one resolved call:

| Relation | Fact |
| --- | --- |
| app serves service | call to `<Impl as Trait>::route` / `::service` |
| app calls operation | call to a trait method where `Self` is the generated `{Trait}Client` |
| app publishes message | call to `Producer::send` / `Publisher::publish`, with the topic argument |
| app consumes message | handler registration (`add_handler`, `BatchConsumer::new`), with the topic argument |

The probe already resolves method calls across workspace crates and records the enclosing function, so the edges
are method level, and can be traced to the handler or job which makes the call.

## Markers

- `#[api]` / `#[nats_api]` traits and clients: recognised from macro expansion data, no marker. Http method, path
  and subject are read from the attributes at the method's position in source.
- hand written framework functions (`send`, handler registration): matched by path in a lint rule to start with,
  `lint` and `framework` ship from the same repo. If that couples too much, tag them with a tool attribute under
  `#[cfg_attr(probe, ..)]`, which costs nothing in a normal build.

## Style rules to enforce by lint

- an api trait method is only called on the concrete `{Trait}Client`: `fn f<S: UserService>(s: &S)` hides the
  callee. `dyn` is already impossible, the methods return `impl Future`.
- a topic / subject is a const in the interface crate, `pub const ORDER_CREATED: Topic<OrderCreated> =
  Topic::new("order-created")`, and `send` / handler registration take a path to such a const: the name inside
  `Topic<T>` is a runtime value otherwise.
- api traits, message types and topic consts live in a lib crate shared by both sides.

## Limits

- it reports what the code can do, not what the config of one env enables.
- published vs internal (app server vs sys server) is data flow of the router value, not tracked. If needed,
  put it on the trait, e.g. `#[api(internal)]`.
- a call written in a shared lib crate is attributed to every app depending on that crate, by package
  dependencies at first, by reachability from `main` later if that is too coarse.
- callers outside the workspace (frontend, java) are not seen.
- hand written routes (no `#[api]` trait) are not seen.

## Output

`cargo lint` writes the relation report (json, and a diagram for review), and runs the rules configured in
`LintConfig` on it.

## Steps

1. probe: record calls to api trait methods with the `Self` type, and calls to the publish / consume functions
   with the const path of the topic argument.
2. lint: build the app relation graph from the facts and cargo metadata, write the report.
3. lint rules for the style above, then the first architecture rules.
