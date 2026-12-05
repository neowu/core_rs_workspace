# Coding style

## Design

- Always value performance / efficiency / simplicity over strictly correctness / defensive design, let me know if there is any trade off to make.
- Fix bugs at the root with the structurally right design, not the smallest patch. Minimize accidental complexity, accept inherent complexity.
- When a bug comes from messy structure (re-entrancy, unclear ownership, stale state), fix the structure: run workspace-level operations at workspace level, scope ownership to the pending operation instead of self-references.
- Deferring (e.g. `window.defer`) to dodge re-entrancy is a hack, not a fix.
- Prefer strict code over defensive design. A state unreachable by design panics (plain indexing, `unwrap`/`expect`) instead of taking a fallback branch; no untestable dead fallback code.

## Lint

- If a `cargo lint` rule looks wrong, report it instead of contorting code; the lint lives in neowu/core_rs_workspace `tool/lint` and gets improved.
