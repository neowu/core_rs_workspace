# End-to-end tests

Integration crates live under `test/`, one crate per service:
[http](http.md) · [nats](nats.md) · [kafka](kafka.md) · [postgres](postgres.md) · [clickhouse](clickhouse.md).
Framework features that need a downstream crate but no service also get a crate: `validator_test` exercises
the code `#[derive(Validate)]` generates, `time_test`, `number_test` and `task_test` show `framework::time`, `framework::number` and `framework::task`
usage and keep that public API used for the `unused_pub` lint, and `lint_test` runs `cargo lint` on the
workspace in its `assets/` (see [lint](../lint.md)). They use plain `#[test]` and the rules below
do not apply.

`cargo e2e-local` runs the crates that need no external service (`http_test` and the plain `#[test]` crates),
CI runs it too; the package list is in `.cargo/config.toml`, add new service-free crates there.

- Every test uses `#[integration_test]`: it initializes `System`, runs the body in a log action
  named after the fn, and fails with the exception backtrace. Keep one integration test per file,
  since the action sender is process wide and each test owns its runtime.
- Test crates inherit workspace lints. `#[integration_test]` allows `shadow_unrelated` (steps rebind
  `response` etc. so a later assert can't reach a stale value). Tests under `tests/` need no
  `#[cfg(test)]` module: `tests_outside_test_module` only checks `src` (see [lint](../lint.md)).
- Deps used only by `tests/` go in `[dev-dependencies]`, `cargo::unused_dependencies` flags them otherwise.
- Tests run on the multi thread tokio runtime, as apps do, so framework components are started
  with plain `tokio::spawn`.
- Tests exercise real services and transports, own their shutdown signal (cancel, then join the
  spawned component), and assert observable results.
- Start required services with Apple Container (`container start {service}`); create them once
  with `docker/{service}/start_container.sh`. Services are addressed as `{service}.test`.
- Each test sets up its own state (tables, streams, topics), so suites can be rerun without
  manual cleanup.
