# Overview

Rust framework for server-side applications.

Library crates: `lib/`
Application crates: `app/` (`app/log_interface` is a library: kafka topics and messages shared by the log apps)
Tooling crates: `tool/` (`tool/lint` runs `cargo lint`; `tool/probe` is its nightly rustc driver, outside the workspace)
e2e test: `test/`, spec: `@spec/test/spec.md`

# code style

- Default to no comments, Add one only to explain intent or non-obvious behaviour, in at most 2 lines; detail goes to `/spec`
- Prefer straightforward code over unnecessary encapsulation and abstraction
- Format Rust code with `cargo +nightly fmt --all`
- Leave no warning from `cargo lint`: fix, or if the rule does not fit, mark it with `#[expect()]` or `// lint: expect()`
- Use the rules above for routine changes. Consult `spec/coding_style.md` only when a style decision is complex, ambiguous, or requires judgment beyond those rules.

# spec

- update `/spec` to reflect what code and design changed
- for spec doc, only keep key design decisions / behavior / requirements, always goes to code for impl details
