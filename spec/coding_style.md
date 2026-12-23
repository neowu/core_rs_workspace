# Coding style

## Design

- Always value performance / efficiency / simplicity over strictly correctness / defensive design, let me know if there is any trade off to make.
- Fix bugs at the root with the structurally right design, not the smallest patch. Minimize accidental complexity, accept inherent complexity.
- When a bug comes from messy structure (re-entrancy, unclear ownership, stale state), fix the structure: run workspace-level operations at workspace level, scope ownership to the pending operation instead of self-references.
- Deferring (e.g. `window.defer`) to dodge re-entrancy is a hack, not a fix.
- Prefer strict code over defensive design. A state unreachable by design panics (plain indexing, `unwrap`/`expect`) instead of taking a fallback branch; no untestable dead fallback code.

## Modules

- Organize modules by feature or responsibility. Keep closely related types together. Use layers within a feature when they clarify dependency direction.
- Keep sibling dependencies acyclic at every level (`module_cycle`). Point dependencies toward more fundamental concepts, e.g. `web → service → domain`.
- The crate root selects the public API with private modules and explicit re-exports. Keep wiring short and above the modules it coordinates. Children should avoid calling back into parent orchestration.
- A parent can own a type and its private state. Children can implement parts of it in separate `impl` blocks.
- Import from the defining module when its path is accessible. Otherwise use an accessible re-export (`direct_import`).
- Use the narrowest practical visibility. Prefer private, then `pub(super)`, `pub(crate)` and `pub`. Use `pub(in ...)` to limit access to a specific ancestor's subtree.
- Keep shared logic with the concept that owns it. Extract a named sibling when the shared logic represents an independent concept.
- Break cycles by revisiting ownership, merging inseparable concepts, extracting shared concepts or moving coordination up. Use callbacks or traits when control flow must cross dependency direction.
- Keep an inherent cycle only when removing it would make the design harder to understand. Explain why with `// lint: expect(module_cycle) <reason>` above the use.
- Split crates when dependency isolation, a compiler-enforced boundary or a build benefit justifies the cost.

## Lint

- If a `cargo lint` rule looks wrong, report it instead of contorting code; the lint lives in neowu/core_rs_workspace `tool/lint` and gets improved.
