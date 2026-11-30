# Workspace lint review

Keep `module_cycle` and keep `field_write` opt-in for structs whose fields must agree. The first priority is to make `excess_visibility` and `misplaced_item` respect decisions about downstream API. The first new rule worth adding is a check on dependency direction.

## Correctness findings

1. **High priority — `excess_visibility` can hide a supported API.** In a fixture, `pub mod extension` contained a public function marked `expect(unused_pub)` for downstream callers. The harness accepted the function and advised removing `pub` from its module. That change makes the function unreachable through its only public path. Preserve the path needed to reach an explicitly retained API and add this case to the end-to-end fixture. [Visibility analysis](../tool/lint/src/probe/visibility.rs)

2. **High priority — `misplaced_item` contradicts an explicit visibility decision.** The existing fixture marks `a::ten` with `expect(excess_visibility)` for callers in other workspaces. Its expected diagnostic still says to move the function into `b` and make it private. Have `misplaced_item` respect the accepted visibility decision so one downstream API contract needs only one exception. [Fixture](../test/lint_test/assets/visibility/src/a.rs) · [Expected diagnostic](../test/lint_test/tests/lint_test.rs)

3. **Medium priority — `wildcard_match` flags a compiler-required arm.** Matching another workspace crate’s `#[non_exhaustive]` enum triggered a warning to replace the catch-all with named variants. Even after naming every current variant, the consumer must retain a catch-all. Skip the rule for a non-exhaustive enum when the match is outside its defining crate. The rule still applies inside that crate. [Probe](../tool/probe/src/main.rs) · [Rust Reference](https://doc.rust-lang.org/reference/attributes/type_system.html#the-non_exhaustive-attribute)

4. **Medium priority — `unused_pub` misses libraries with a custom root.** Moving the fixture’s library root from `src/lib.rs` to `src/public_api.rs` and updating `[lib].path` made the warning for its unused function `six` disappear. The check assumes a fixed filename. Use the library target kind and `src_path` from Cargo metadata so consumers of the lint can use either layout. [Library detection](../tool/lint/src/probe/visibility.rs) · [Cargo targets](https://doc.rust-lang.org/cargo/reference/cargo-targets.html#library)

## Efficiency

A warm `cargo lint --custom-only` took 1.18 seconds on this workspace. Keep the compiler-facts architecture and prioritize the correctness fixes above.

- **Remove `missing_workspace_dependency`.** Cargo rejects a missing inherited dependency while loading the manifest, before the normal `cargo lint` entry point can report it. Removing this rule also removes the linear scan of root declarations for every inherited dependency. [Dependency check](../tool/lint/src/workspace_dependencies.rs)
- **Compute strongly connected components once if module graphs grow.** The cycle check repeatedly searches for reachability and scans the edge map at each breadth-first step. An adjacency list and one component pass can identify each cyclic group. Within each group, select the edge with the fewest mentions and run one breadth-first search for the return path. This preserves the diagnostic that shows the shortest cycle through the suggested cut. [Cycle search](../tool/lint/src/probe/cycle.rs)

## Recommended additions

1. **Enforce declared dependency direction.** A single edge can violate a library boundary while the graph remains acyclic. Start with one configurable constraint for this workspace. A production library under `lib/` cannot take a normal dependency on a crate under `app/`, `test/`, or `benchmark/`. Include target-specific normal dependencies. Cargo metadata supplies the dependency facts, and the warning can point to the offending manifest entry.

2. **Protect explicitly designated macro-only APIs.** The HTTP API contract reserves `ApiClient::__new` and `ApiClient::__call` for the generated client. A handwritten downstream call compiles and couples application code to these internals. Report direct handwritten cross-crate uses of designated helpers and point the caller to the generated client. Keep designation explicit because `#[doc(hidden)]` alone does not establish a macro-only contract. [API contract](../spec/http_server_api.md#apiclient-methods-are-macro-only) · [Generated call](../lib/framework_macro/src/api.rs)

## Verification

`cargo lint` passed on the workspace. `cargo test -p lint -p lint_test` passed all 19 lint unit tests and the end-to-end fixture. Additional reproductions used a temporary copy of the fixture. The warm timing is a single local measurement.
