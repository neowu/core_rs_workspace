# End-to-end tests

E2e test crates live under `test/`, one crate per service:
[http](http.md) · [nats](nats.md) · [kafka](kafka.md) · [postgres](postgres.md) · [clickhouse](clickhouse.md) · [valkey](valkey.md).
`task_test` and [`scheduler_test`](scheduler.md) need no service but start the system, so they are here too. `lint_test` is the one crate with a
plain `#[test]`, and the rules below do not apply to it: it runs `cargo lint` on the workspace in its
`assets/` (see [lint](../lint.md)), which builds the nightly probe.

`test/` is for `#[e2e_test]` tests and tests that need a downstream crate. A test that opens sockets is here too,
in the crate of its service, if the public api reaches what it checks, also when a fake server on loopback is all it
needs. One that checks private items or state stays a unit test, as those of `Link` and `Puller` in `framework_nats`
do: nothing is made `pub` to move it. Any other test that only needs
its own crate is a unit test and stays there, in `#[cfg(test)] mod tests`: the usage tests of
`framework::time` and `framework::number` are, and the tests of what `#[derive(Validate)]`
generates, in `framework::validate`. A unit test that reads asset
files keeps them in the crate's `tests/assets/`, as the api validator tests of `log_processor` do; the
crate's `tests/` holds no test code. No test keeps an item `pub` or alive, see [lint](../lint.md).

`cargo e2e-local` runs the crates that need no external service (`http_test`, `scheduler_test`, `task_test` and `lint_test`),
CI runs it too; the package list is in `.cargo/config.toml`, add new service-free crates there.

- Every test uses `#[e2e_test]`: it initializes `System`, runs the body in a log action
  named after the fn, and fails with the exception backtrace. Keep one e2e test per file,
  since the action sender is process wide and each test owns its runtime.
- Test crates inherit workspace lints. `#[e2e_test]` allows `shadow_unrelated` (steps rebind
  `response` etc. so a later assert can't reach a stale value). Tests under `tests/` need no
  `#[cfg(test)]` module: `tests_outside_test_module` only checks `src` (see [lint](../lint.md)).
  Clippy takes only the test fn as test code, so a file whose helper fns `unwrap` starts with `#![cfg(test)]`.
- Deps used only by `tests/` go in `[dev-dependencies]`, `unused_dependency` flags them otherwise, and a
  dev-dependency no target uses.
- Tests run on the multi thread tokio runtime, as apps do, so framework components are started
  with plain `tokio::spawn`.
- Tests exercise real services and transports, own their shutdown signal (cancel, then join the
  spawned component), and assert observable results.
- Start required services with Apple Container (`container start {service}`); create them once
  with `docker/{service}/start_container.sh`. Services are addressed as `{service}.test`.
- Each test sets up its own state (tables, streams, topics), so suites can be rerun without
  manual cleanup.
