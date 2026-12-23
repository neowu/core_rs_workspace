# Coding style

## Design

- Always value performance / efficiency / simplicity over strictly correctness / defensive design, let me know if there is any trade off to make.
- Fix bugs at the root with the structurally right design, not the smallest patch. Minimize accidental complexity, accept inherent complexity.
- When a bug comes from messy structure (re-entrancy, unclear ownership, stale state), fix the structure: run workspace-level operations at workspace level, scope ownership to the pending operation instead of self-references.
- Deferring (e.g. `window.defer`) to dodge re-entrancy is a hack, not a fix.
- Prefer strict code over defensive design. A state unreachable by design panics (plain indexing, `unwrap`/`expect`) instead of taking a fallback branch; no untestable dead fallback code.

## Modules

- Organize modules by feature or responsibility, and keep closely related types together. Use layers within a feature when they clarify dependency direction.
- Point dependencies toward more fundamental concepts, e.g. `web → service → domain`.
- Keep the crate root and parent modules to short wiring above the modules they coordinate. A child returns its outcome instead of calling back into the parent's orchestration.
- A parent can own a type and its private state, with children implementing parts of it in separate `impl` blocks.
- Keep shared logic with the concept that owns it. Extract a named sibling when it is an independent concept, not a `utils`.
- Break a cycle by revisiting ownership, merging inseparable concepts, extracting a shared concept or moving coordination up. Use a callback or trait when control flow must cross the dependency direction.
- Split a crate when dependency isolation, a compiler-enforced boundary or a build benefit justifies the cost.

## Lint

- If a `cargo lint` rule looks wrong, report it instead of contorting code; the lint lives in neowu/core_rs_workspace `tool/lint` and gets improved.
