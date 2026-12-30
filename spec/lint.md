# Workspace lint

```sh
cargo lint
cargo +nightly fmt --all -- --check
```

Every rule is a warning, the workspace's own and the Clippy and rustc lints `Cargo.toml` turns on, and
no warning is left: each is fixed, or excused where it stands with `#[expect(.., reason = "..")]` or the
rule's marker comment. Only what does not compile is an error. The repository Cargo configuration denies
warnings in every build (`[build] warnings = "deny"`), and `cargo lint` fails on any.

## Packaging

The checks live in the `lint` library (`tool/lint`) so other workspaces can run them the
same way this one does. Each workspace keeps a thin `xtask` binary member that calls
`lint::run(&LintConfig { .. })`, plus the Cargo alias
`lint = "run --quiet -p xtask -- lint"`. Customization is passed in code through
`LintConfig` (`max_file_lines`, default 500; `max_nesting`, default 3; `max_comment_lines`, default 2;
`max_closure_lines`, default 50; `e2e_tests`, default none), not a config file. Other
workspaces depend on it via git, like the other framework crates.

The workspace is located at runtime: the library reads `CARGO_MANIFEST_DIR` and
`CARGO`, which `cargo run` sets for the wrapper binary, so it checks the workspace
that contains the wrapper rather than wherever the library was compiled from. It
must therefore be started through `cargo run`.

`cargo lint` runs repository checks through the `xtask` workspace member, then
Clippy with `--workspace --all-targets -- -D warnings`. Either phase failing makes
the command fail. `cargo lint --custom-only` runs only the repository checks.
Repository checks are printed as warnings, and any of them fails the command, so a caller
that only reads the exit status cannot miss one.
CI uses the same command as local development.
Unit tests live in the same file as the code they test, in a `#[cfg(test)] mod tests`.
The probe rules are tested end to end instead, by `test/lint_test`: it runs `cargo lint --custom-only`
on a small workspace of real sources in its `assets/` and compares the diagnostics, so facts are never
written by hand.

Diagnostics are printed to stderr in rustc style, with the rule as the code and the manifest or source
file relative to the workspace root. They end with one `help[<rule>]` block per reported rule: what the
rule asks for, the usual fix, and its marker if it has one. Other workspaces get `lint` from git, and
their agents should act on a warning without reading its source. The text is kept beside each rule in the code.

There is no JSON output for editors: every run checks the whole workspace, with the probe on top of
Clippy, which is too much for each save.

## Dependency layout

`[workspace.dependencies]` holds only dependencies shared by two or more members.
A dependency used by a single member is declared in that member's manifest with
its own version, source, and features. Once a dependency is declared in the root,
every member inherits it with `workspace = true`, adding member-specific features,
optionality, and default-feature settings as needed. This applies to normal,
development, build, and target-specific dependencies, and to registry, Git, and
local path dependencies alike.

| Rule | Requirement |
| --- | --- |
| `inherit_workspace_dependency` | A member does not declare directly a package that the root declares. |
| `duplicate_dependency` | A package declared directly by more than one member moves to the root. |
| `unshared_workspace_dependency` | Each root declaration is inherited by at least two members; otherwise it belongs in that member. |
| `wildcard_dependency` | Registry dependencies in the root and members specify a version other than `*` (or an equivalent such as `x`, or none). Path and Git dependencies are exempt. |

`wildcard_dependency` replaces Clippy's `wildcard_dependencies`, which reads neither the root declarations nor a
missing version.

A root declaration no member inherits is reported by Cargo's `unused_workspace_dependencies`, on by default,
so there is no rule for it here.

Path dependencies on workspace members are exempt from `unshared_workspace_dependency`, so a workspace
crate with a single user (such as `lint`, used only by `xtask`) is still named in the root and inherited.

A package overridden in any root `[patch.<source>]` table counts the patch as a root use,
so it is exempt from `unshared_workspace_dependency` and may stay in the root with a
single inheriting member, keeping the declaration next to its patch.

## E2e test crates

| Rule | Requirement |
| --- | --- |
| `dev_dependency` | Only an e2e test crate has dev-dependencies. |
| `e2e_test_outside_e2e_crate` | Only an e2e test crate has `#[e2e_test]` tests. |

A test is a unit test, which only needs its own crate, or an e2e test, in a crate that holds nothing else, where
tests that open sockets go too if the public api is enough (see [test](test/spec.md)). The
two rules keep the line from both sides, by what a test needs and by what it runs: a dev-dependency brings in
another crate, and `#[e2e_test]` starts the system and may call services.

A unit test checks its crate with what the crate depends on anyway, in `#[cfg(test)] mod tests`, where it
reaches private items; the files it reads are in the crate's `tests/assets/`. A test file in the crate's
`tests/` is another crate, which gains nothing here and needs `pub`. A test that needs another library, or
another workspace crate, is an e2e test and lives in a crate of its own, so the manifest of a library or
application lists only what it ships with. `unused_dependency` closes the other way in: a crate
only tests use cannot be a normal dependency. Dev-dependencies are also the one place Cargo allows a
circle between crates, which goes with them.

A test justifies nothing in the crate it tests: no dependency, no `pub` and no item. The same holds for
examples and benches. `unused_dependency` and `unused_pub` read "used" as used by a library or binary built
without `cfg(test)`, outside the e2e test crates. Visibility inside a crate is the one thing a unit test
may hold, since it is no API and rustc's `dead_code` already ignores tests there.

`LintConfig::e2e_tests` names the member directories, relative to the workspace root, of the e2e test
crates; every `[dev-dependencies]` declaration of another member is reported, target-specific ones
included, and so is one that only adds features to a normal dependency. Examples and benches build with
dev-dependencies too; they use what the library or binary uses, or move to a crate of their own. A directory
no member is under is an error. There is no exception; the test moves.

`#[e2e_test]` is found as written, by the last segment of the attribute path, in `src`, `tests`,
`examples` and `benches` of every member that is not an e2e test crate, and reported at the function.

An e2e test crate is all test code, so its own tests are the callers of its helpers.

## Unused dependencies

| Rule | Requirement |
| --- | --- |
| `unused_dependency` | A normal dependency is used by the library or binary of its package, built without `cfg(test)`. A dev-dependency is used by one of the package's targets. |

Cargo's `unused_dependencies` reports a dependency no target uses, and skips dev-dependencies. That lets a
normal dependency stay when only `#[cfg(test)]` code, `tests/`, an example or a bench uses it, and lets an
e2e test crate keep a dev-dependency nothing uses. This rule covers both, from the probe's facts: the
dependencies Cargo passed to each compilation, and the ones a path of the crate named.

- A dependency only tests, examples or benches use is removed, or what needs it moves to an e2e test crate.
  In an e2e test crate, what only `tests/` uses is a dev-dependency.
- A dependency declared only to turn on a feature of another is named once, `use name as _;`.
- Build dependencies are left to Cargo. Only the configuration compiled is seen: an optional dependency
  whose feature is off, and one for another platform, are not checked.
- Reported at the declaration in the member's manifest. There is no exception.

## Dependency identity

Packages are identified by their `package` name, so renamed dependencies count as
the same package. Root use is counted by root key and distinct member; a member
declaring the same dependency in several sections or targets counts once, and
optional or inactive platform-specific declarations count as uses. These checks
read manifest references; `unused_dependency` separately checks usage in source code. Diagnostics identify
the manifest, line, column, and rule; violations produce a nonzero exit status.

## File length

| Rule | Requirement |
| --- | --- |
| `file_too_long` | A Rust source file has at most `max_file_lines` (default 500) lines, not counting the top-level `#[cfg(test)] mod tests`. |

Files are parsed with `syn` so the test module is excluded by its attribute rather
than by layout; `cfg_test_outside_test_module` leaves no other `cfg(test)` item to exclude. Only `.rs` files under each member's `src` are checked; build
scripts, `tests/`, benches, and examples are exempt. A test module in a separate
file (`#[cfg(test)] mod x;`) is not recognized as test code, which is why unit tests
stay inline. Files that do not parse are skipped and left to the compiler. The
diagnostic points at the first line past the limit.

## Test modules

| Rule | Requirement |
| --- | --- |
| `tests_outside_test_module` | A test function under a member's `src` is inside a `#[cfg(test)]` module. |
| `cfg_test_outside_test_module` | Under a member's `src`, `cfg(test)` is written only as `#[cfg(test)] mod tests { .. }`. |

Replaces the Clippy lint of the same name, which cannot tell `src` from `tests/`: files under
`tests/` only build for test, so a `#[cfg(test)]` module adds nothing there, and they are not
checked. Neither are benches and examples.

A test function is one with an attribute whose last path segment is `test` (`#[test]`,
`#[tokio::test]`) or `e2e_test`. Files are read as written, like `file_too_long`: a test a
macro writes is not seen, and a test module in a separate file (`#[cfg(test)] mod x;`) is not
recognized, so its tests are reported. There is no exception; a test can always move into a
`#[cfg(test)] mod tests`.

Code outside `mod tests` is the same with and without tests. A helper only tests need lives in
`mod tests`; code should be testable as it is, and what needs more setup than that is an e2e test.
So `cfg_test_outside_test_module` reports every condition that mentions `test`: `#[cfg(test)]` on a
function, field, `use`, impl, a module of another name or a module in a separate file, and also
`#![cfg(test)]`, `cfg(not(test))`, `cfg(any(test, ..))`, `#[cfg_attr(test, ..)]` and `cfg!(test)`.
Inside `mod tests` nothing is checked. The source is read as tokens, so the inside of a macro
invocation is covered and what a macro expands to is not. There is no exception.

## Item order

| Rule | Requirement |
| --- | --- |
| `item_order` | A module is written as private `use`, `mod x;` declarations, `pub use`, code, and `#[cfg(test)] mod tests` last. |

Every file reads the same way down: what it takes in, what it is made of, what it hands on, then the code. Item
order means nothing to the compiler, so the one order costs nothing.

- `pub use` is any `use` that is not private. It follows the `mod x;` declarations because rustfmt
  (`group_imports`) sorts consecutive `use` together whatever their visibility; only the declarations keep the
  two blocks apart. A module without `mod x;` declarations therefore has one `use` block, private and not.
- `extern crate` goes with the private `use`. An inline `mod x { .. }` is code, as is an item macro such as
  `thread_local!`.
- `macro_rules!` is the one item the compiler reads by position: a module that uses the macro and a `use` that
  re-exports it both come after it. A `macro_rules!` definition, and a `use` of just its name, have no place.
- Only order is checked, not what is between the parts. Each module is checked on its own, inline ones too; a
  `use` inside a function is not an item of the module.
- Checked where comments are. Reported once per module, at the first item that comes after a later part.

Clippy's `items_after_test_module` covers only the last part. There is no exception.

## Macro imports

| Rule | Requirement |
| --- | --- |
| `macro_use` | No `#[macro_use]` on a `mod` or an `extern crate`; a macro is imported by path, `use crate::exception;`. |

`#[macro_use]` puts a module's macros in scope by position: only the modules declared after it see them, so the
order of `mod` declarations carries meaning (and rustfmt stops sorting them), and a call does not show where its
macro comes from. A `#[macro_export]` macro is an item of the crate root, imported as any other, the way
dependent crates already do.

- A macro used in the file that defines it needs no import; `item_order` covers where the definition goes.
- Checked where comments are, inline modules too. Clippy's `macro_use_imports` covers only `#[macro_use]` on an
  import, not on `mod`.

There is no exception.

## Comments

| Rule | Requirement |
| --- | --- |
| `comment_too_long` | A comment is at most `max_comment_lines` (default 2) lines, each at most as wide as rustfmt's `max_width`. |

A comment says why, or records a decision; what the code does is read from the code, and design, usage and
examples live in the spec, which a comment can name. A lint cannot judge what a comment says, so it bounds how
much: what does not fit two lines is the kind of text that belongs in the spec. The width is bounded because
rustfmt does not wrap comments, and a line count means little without it. It is not a setting: it is read from
`max_width` in the workspace root's `rustfmt.toml` (rustfmt's default of 100 without one), so comments are as wide
as code.

- A comment is a block of adjacent lines that hold nothing but a comment: `//`, `///`, `//!` and `/* */` alike,
  so a doc comment and a plain comment that touch are one. A comment after code on its line is not counted.
- `// lint:` marker lines are not counted in the block; their width is.
- Checked in every `.rs` file under a member's `src`, `tests`, `examples` and `benches`. Comments are found by
  lexing, so `//` in a string literal is not one, and a file that does not parse is still checked.

There is no exception; the comment is shortened, or its content moves to the spec.

## String literals

| Rule | Requirement |
| --- | --- |
| `newline_escape_in_multiline_string` | A string literal that spans lines holds no `\n`. |

A literal broken over source lines, by a real line break or a `\` continuation, that also writes `\n` has two
sets of lines, and the printed text cannot be read off the source. Text of several lines is written as one
single-line string per line (a slice of lines, a `writeln!` each), or with real line breaks in the literal. A
single-line string may use `\n`.

Checked where comments are, in every kind of string literal that has escapes; a raw string has none. Reported at
the first `\n` of the literal. There is no exception.

Rule help text follows it: one string per printed line.

## Field names

| Rule | Requirement |
| --- | --- |
| `field_name_prefix` | A field name does not start with its struct's name, and the fields of a struct do not all share a prefix. |

A prefix says who owns the field, which the struct already does: `Order.order_id` is `Order.id`, and fields that
all start with `http_` belong to a struct named for it, or to one of their own. A suffix is the kind or unit of
the field (`connect_timeout`, `read_timeout`, `user_id`, `order_id`), and repeating it is the point.

Replaces Clippy's `struct_field_names`, which reports suffixes the same way and cannot be told not to.

- Struct name: reported for each field, in a struct of any size, when the rest is a name of its own. Where the
  rest is a keyword, the prefix is why the field has it (`Event.event_type`), and it stays.
- Shared prefix: whole words all fields start with, in a struct of at least three named fields, reported once at
  the struct. Not reported when every field is a `bool`, since flags read as `is_x`.
- Checked under a member's `src`, in structs as written; tuple structs, enum variants and what a macro writes
  are not.

There is no exception; a field can be renamed, and `#[serde(rename)]` keeps a name others depend on.

## Error codes

| Rule | Requirement |
| --- | --- |
| `error_code_outside_module` | `ErrorCode::new` is written only in a `const` of a module named `error_code`. |

Every error code a crate raises is declared once and in one list, so a reviewer reads them in one place and a
call site names a const instead of repeating a string. The module is an `error_code.rs` (or
`error_code/mod.rs`) or an inline `mod error_code { .. }` at any depth. Inline is the convention, one per
application or single-purpose crate and one per subsystem of a crate that holds several; neither is checked.

- Tokens are read, not expressions, so a call in a macro argument is seen:
  `exception!(code = ErrorCode::new(".."), "..")` is reported. Any path ending in `ErrorCode::new` counts; a
  renamed import is not seen.
- A code received from another service is deserialized (`ErrorResponse.code`), never built with `new`.
- Checked under a member's `src`; `#[cfg(test)]` modules, `tests/` and examples make codes where they need them.

There is no exception.

## Display and Debug

| Rule | Requirement |
| --- | --- |
| `stateful_display` | `fmt` of a `Display` or `Debug` impl changes no state and logs nothing. |

Formatting is not run exactly once: an `error!` message is formatted into the trace and again for
`error_message`, a message past a length limit is cut short, and a line under the log limit is not formatted
at all. A `fmt` that counts, caches or logs is therefore wrong in some of them, and a `log!` inside one is
dropped, since the action is already borrowed by the line being written.

- Reported by name: `.borrow_mut()`, `.take()`, `.lock()`, `.set(_)`, `.replace(_)`, `.store(_, _)`,
  `.swap(_, _)`, `.fetch_*` and `.compare_exchange*`, and the macros `log!`, `warn!`, `error!`, `context!`,
  `stats!` and `span!`. The argument count tells `Cell::replace(v)` from `str::replace(a, b)`.
- The body of `fmt` is read as written, with macro arguments that parse as expressions (`write!`). A function it
  calls is not followed, so this catches the direct case, not every one.
- Checked under a member's `src`; `#[cfg(test)]` modules are not.

There is no exception.

## Nesting

| Rule | Requirement |
| --- | --- |
| `deep_nesting` | Control flow in a function is nested at most `max_nesting` (default 3) levels. |

Code reads in a line when a function decides one thing at a time; what is nested deeper is flattened with an
early `return` or `continue`, `let .. else`, `?`, a combined condition, or moved into a function of its own.

- `if`, `match`, `for`, `while` and `loop` are one level each. An `else if` chain is one level, and a `match`
  arm adds none of its own.
- Closures, `async` and `unsafe` blocks and plain blocks are no level and do not start over: only how deep the
  decisions go is counted, not indentation. A function inside a function starts at zero.
- Reported once, at the keyword where the limit is first passed.

Clippy's `excessive_nesting` counts every block instead (modules, impls, closures, struct literals), so its
limit says little about control flow, and it is set in each workspace's `clippy.toml`.

Files are read as written, like `file_too_long`: code inside a macro invocation is not seen. `#[cfg(test)]`
modules, impls and functions are not checked. There is no exception; an application with deep code raises
`max_nesting` and lowers it as the code is flattened.

## Closures

| Rule | Requirement |
| --- | --- |
| `closure_too_long` | A closure or `async` block has at most `max_closure_lines` (default 50) lines of code. |

A long closure or `async` block is a function without a name or signature, and what it captures is written
nowhere; it moves into a `fn` or `async fn` that takes what it needs. `deep_nesting` gives closures and blocks
no level, so this is what bounds them.

- Lines are counted from the first to the last line of the closure or block, without blank lines and lines
  that hold only a comment, as Clippy's `too_many_lines` counts a function.
- Every closure and `async` block is checked, one inside another too, and one that is the whole body of its
  function. `|| async { .. }` is one body, reported as the closure.
- Reported at its start.

Clippy has no such lint: `too_many_lines` counts a closure's lines in the function around it, so the function
limit is all that holds one.

Files are read as written, like `file_too_long`: code inside a macro invocation is not seen. `#[cfg(test)]`
modules are not checked. There is no exception; an application with long closures raises `max_closure_lines`
and lowers it as they are moved.

## Probe

`unused_dependency`, `unused_pub`, `excess_visibility`, `field_write`, `wildcard_match`, `misplaced_item`,
`module_cycle`, `crate_root_use`, `direct_import`, `foreign_reexport` and `track_caller_fn_value` read what the
compiler resolved, not names, so two items of the same name are never confused. They run in two phases:

1. **Facts.** `tool/probe` is a rustc driver, built with the latest nightly (its
   `rust-toolchain.toml` names the unpinned `nightly` channel), which that toolchain's `cargo check --workspace --all-targets`
   runs in place of rustc for workspace members. For each compilation it writes one JSON
   file: the non-private items, modules, struct fields, enum variants and trait items the
   crate defines, and every use of a workspace item, with the module and the function or
   type it is in, and how it is used: called, constructed, matched in a pattern, written,
   mutably borrowed, or only named. A catch-all arm of a match on an enum is recorded as a
   use of the enum. Every `use` that is not private is written with what it names, also outside the
   workspace, and so is every `#[track_caller]` function named as a value, and every dependency passed to the
   compilation with whether a path named it. The probe holds no rule.
2. **Rules.** `lint`, on stable, reads the files and reports.

The probe is not a workspace member and nothing depends on it, so stable builds, Clippy
and rust-analyzer never compile it. `lint` finds its source beside its own, also as a git
dependency, and builds it on first use. The toolchain is not installed automatically; the
error names the `rustup` command, which CI runs as a step. The nightly is not pinned: the
latest one is assumed everywhere, and when it breaks the probe, the probe is fixed, since
only linting is affected. Workspaces using `lint` from git update it when that happens. Warnings are capped while
probing, since the workspace is linted on its own toolchain.

Everything is kept under `target/probe/<hash of the probe source>/`: the probe binary,
a check cache of its own so stable artifacts are untouched, and the facts. Cargo skips
crates that have not changed and their facts stay on disk, so a run after a small change
is fast. Only facts of artifacts cargo reports for the run are read; stale files are
ignored.

How the facts are read:

- An item is identified by the file, line and column of its name, which is the same from
  every crate that sees it. A crate is identified by its root file, so a library and its
  unit tests are one crate, and the files of its `tests/`, examples and binaries are others.
- Items are taken from compilations without `cfg(test)`, so test-only items are not
  checked; uses are taken from all compilations.
- A use is a resolved path, method call, field access, or field named in a struct literal
  or pattern, also inside macro expansions. `Type { ..base }` uses every field, and so
  does calling or matching the constructor of a tuple struct. A constructor or variant is a
  use of its type, and a use of a trait's item is a use of the trait. A type alias in an
  interface is also a use of the types it stands for, as rustc reads it.
- A module is used by every path that goes through it. Such a use counts for where the
  module must be visible, not as a use of the module by `module_cycle`, since the module
  may only re-export the item.
- A use of an item inside its own definition, inside an impl of it, or in what a derive
  wrote for it, is the item using itself. A field is its type's own, and so is a variant a derive names
  without making it from other data. `use` declarations are imports. Neither makes an item used, but both
  count for where it must be visible.

Checked: functions, inherent methods and associated consts, structs, enums, unions,
traits, type aliases, consts, statics, modules, and named and tuple struct fields under a
member's `src`, including items a `macro_rules!` invocation names by argument, reported at
the invocation. Enum variants and the methods and constants of traits have no visibility of
their own and are checked only for being used.

Not checked: fields of enum variants, associated types of traits, trait impls, `use`
declarations, `#[cfg(test)]` items, proc macro entry points, and items whose name a macro
writes.

Limits: only the configuration compiled is seen, so an item used only under another
target or feature looks unused, and a path in a `macro_rules!` body is seen only where
the macro is invoked in the workspace. The path of a macro invocation (`a::b::submit!`) is
resolved before the facts are taken, so a module only such paths go through looks unused.
All are handled with the exceptions below.

Exceptions are comments, since stable Rust rejects lint names of unknown tools in
`#[expect]`: `// lint: expect(<rule>)` (a reason may follow) in the comment block directly
above an item or field, above its attributes, or between them and its name. An item a
macro writes around a name given by argument starts inside the macro, so its marker goes
directly above the line of the name. Like
`#[expect]`, a marker must excuse something: one on an item the rule would not report is
itself reported, as `unfulfilled_lint_expectations`, so exceptions do not outlive their
reason. There is no exception wider than an item.

Every comment of the form `// lint: <verb>(<rule>)` is checked, so none is left behind
when a rule or the code under it goes. The markers are `expect(unused_pub)`,
`expect(misplaced_item)`, `expect(module_cycle)`,
`expect(wildcard_match)`, `expect(foreign_reexport)` and
`enforce(field_write)`; any other
verb or rule is reported as `unknown_lints`. One that is not directly above something its
rule checks, such as a private item, is reported as `unfulfilled_lint_expectations`.

## Visibility

| Rule | Requirement |
| --- | --- |
| `unused_pub` | The `pub` of a library's item, module or field is used by another library or binary of the workspace, as something other than itself and `use` declarations. |
| `excess_visibility` | Inside its crate an item, module or field is no more visible than its uses need: `pub(crate)` only if a module outside the defining module and its children uses it. Nothing in a binary is `pub`. |

The crate is the boundary, and each rule has one side of it. `pub` on a library is a promise to other
crates, so `unused_pub` asks the workspace who takes it up, and it alone has a marker. Inside a crate
visibility is organisation, which `excess_visibility` holds to what the uses need, with no exception.
rustc's `dead_code` covers what is not `pub` and nothing uses, and `unreachable_pub` the `pub` a crate does
not export. Neither sees a `pub` item of a binary, or a field or module no one needs open.

Both rules:

- The defining module is the one the item is private to: for a method, the module of its
  impl. `pub(super)` and `pub(in path)` are treated as `pub(crate)`.
- A name in an interface (signature, field type, bound, alias, enum variant, trait
  definition) must stay as visible as that interface needs to be, matching rustc's
  `private_interfaces`. This is solved to a fixed point, so one run reports a whole chain.
  An associated type in a trait impl is as visible as the impl's self type. Only its own crate holds an
  item this way: a signature in another crate is a caller's use or it is not, so a helper of an e2e test
  crate keeps nothing `pub`.
- Advice never asks for what rustc rejects. Only an interface that is itself reported is
  taken at the visibility it needs; one that is unused, only used by tests or marked stays
  as declared, and so does what it names, until it is removed or narrowed.
- A module needs to be as visible as the paths written through it. One that its parent
  only re-exports from is private, which makes the parent the single way in.

### `unused_pub`

- A library is the member's library target as Cargo reports it, so `[lib] path` may put its root anywhere.
- The workspace is treated as the universe, so `pub` must be used by code that ships. What nothing uses
  is removed. What only its own crate uses is narrowed, to `pub(crate)` or private. What only tests,
  examples or benches of another crate use is reported as used only by them: the test moves into the
  crate, or the item is removed.
- A type that only has impls, or that is only re-exported, is unused. A `pub use` is a way to the item, not
  a use of it: the item is reported with the lines of its `pub use` declarations in its crate, which rustc
  rejects unless they are narrowed with it.
- A variant of a `pub` enum must be named, and a method or constant of a `pub` trait called
  or read; implementing a trait method is not using it. What a derive writes names every variant, which
  is no use of one, unless it makes the variant from other data, as `Deserialize` and `Default` do and
  `Clone` does not. They are reported once, on the enum or trait, when that is unused itself.
- Tests are callers only of an e2e test crate, a member under a directory `LintConfig::e2e_tests` names: it
  is all test code, so its tests are the callers of its own items, not of what they test. A helper library
  for tests lives there too; how other members depend on a library decides nothing.

Exception: `// lint: expect(unused_pub)`, for API meant for callers outside the workspace, the one reason
for `pub` the workspace cannot show. A framework workspace marks the API its own applications do not use;
no test holds it.

- On a struct, enum or trait it covers the `pub` fields, variants and items, and a marker on one of those
  is then reported. On a struct it is needed when the struct or one of its fields would be reported.
- The `pub` modules above a marked item keep `pub`, since other workspaces reach it through them. When
  the item has a `pub use`, the modules above that declaration are kept instead.
- It is reported once another crate of the workspace uses the item, and when it is not above the `pub` of
  a library.

### `excess_visibility`

- Every use in the crate counts, a unit test in the `mod tests` of another module included: it can only
  hold `pub(crate)`, and the item is reported again once the test is gone.
- A binary exports nothing, so a `pub` item in one is reported whether or not it is used; rustc's
  `dead_code` sees it once it is narrowed.
- Any other item nothing uses outside tests is left to rustc's `dead_code`, since narrowing it makes it
  dead code. Fields and modules are reported either way.
- There is no marker: what is wider than its uses is narrowed.

## Field writes

| Rule | Requirement |
| --- | --- |
| `field_write` | A function outside the module of a struct marked `// lint: enforce(field_write)` changes it in at most one place. |

Most structs are data: they are filled in and passed on, and their fields are open on
purpose. The rule is therefore off unless a struct asks for it, with the marker in the
comment block above it, for a struct that keeps state its fields must agree on.

For such a struct, one change from outside is what a setter would do, and a setter adds
nothing, so it is allowed. A function that changes two fields, or one field twice, holds
logic about the struct's state; it is reported at its first change, to be moved into a
method of the struct.

- A change is an assignment or a mutable borrow of a field or of a place inside it,
  including the borrow a `&mut self` method call takes. What is behind a reference the
  field holds is not the field.
- Changes are counted per function and struct, by the line they are on. Code in an impl of
  the struct, in any module, and code in the module the fields are private to is not
  counted. Tests may change anything.

Limits: a field changed through a `ref mut` or `&mut` pattern binding, or through interior
mutability, is not seen.

## Wildcard matches

| Rule | Requirement |
| --- | --- |
| `wildcard_match` | A `match` on an enum defined in the workspace has no catch-all arm. |

In one workspace, adding a variant should make the compiler point at every match that has
to decide about it. A catch-all arm takes the new variant silently, so the variants are
named instead. Enums from outside the workspace are not checked: their variants are not
ours to follow.

- A catch-all arm is `_` or a bare binding without a guard, also behind `&` or as one side
  of `|`.
- Only the type matched on is checked, through references: an enum inside a tuple, an
  `Option` or another pattern is not, and neither are `if let`, `let else` and `matches!`,
  which say they care about one shape.
- Arms written by a macro, and tests, are not checked.

Exception: `// lint: expect(wildcard_match)` directly above the arm, for a match that is
about a few variants of a large enum.

## Misplaced items

| Rule | Requirement |
| --- | --- |
| `misplaced_item` | A function, constant or static is not used by only one other part of its crate while needing nothing private to its own module. |

Such an item can move to the module that uses it and be private there: one name less for
the rest of the crate, nothing else widened, and no module cycle created, since its user
already depended on its module and its module never used it. Whether it also reads better
there is a judgement (it may be grouped by topic on purpose), so each finding is decided
once: the item is moved, or marked with `// lint: expect(misplaced_item)` and the reason it
stays. The marker is reported when the rule would no longer report the item.

An item is reported when all of these hold:

- Every use of it, outside the unit tests of its crate, is in one module of its crate or under it, and that
  module is neither above its own module (a module split into children) nor inside it
  (`excess_visibility` then applies). The module uses it itself: modules that only share a parent are
  several users, and the item is shared where it is.
- Everything its signature and body use is visible from that module as declared: items of
  other crates, items in modules around the user, and `pub` or `pub(crate)` items reached
  through `pub` or `pub(crate)` modules. An item that needs something private belongs
  where it is.
- A constant or static is one of a table when its module holds others: it is reported only when every
  constant and static of its module that other modules can see is.

Not checked: methods and types, which bring their impls along, items used by another
crate, its tests included, which could not reach a private item, items marked
`// lint: expect(unused_pub)`, which stay `pub` for other workspaces, and constants of
a module named `error_code`, which `error_code_outside_module` keeps there.

## Module cycles

| Rule | Requirement |
| --- | --- |
| `module_cycle` | Sibling modules of a crate do not use each other in a circle. |

Modules that use each other have no order to be read in and cannot be changed apart, so the
uses between the children of every module, and of the crate root, form a graph without
circles. Crates need no check, since Cargo keeps them in order. A module and the modules
inside it are read together: uses between a module and its own descendants do not count,
and a use of anything inside a sibling is a use of that sibling.

Every use of an item is a use of the module that owns it, through any re-export or glob
import, and method calls and field accesses count as well as paths. Uses in compilations
with `cfg(test)` are skipped; tests may use anything.

One diagnostic is reported per set of modules that reach each other. It names the members
and shows the shortest circle through the use with the fewest mentions, which is the
cheapest to cut and where the diagnostic points; other circles in the set appear once that
one is cut.

Exception: `// lint: expect(module_cycle)` directly above a use leaves it out of the graph.
It covers the uses on that line, and is not needed unless one of them is part of a circle.

## Crate root

| Rule | Requirement |
| --- | --- |
| `crate_root_use` | No module of a crate uses an item the crate root defines. |

The root declares and wires every module, so a module that uses an item of the root closes a circle, and
`module_cycle` does not see it: uses between a module and its descendants do not count. An application state in
`main.rs` hides that the state holds a service whose module takes the state. In a module of its own, `state`, the
same uses are between siblings and are checked.

- An item is judged by where it is defined, so what the root only re-exports is free. A type or trait is reported
  once, with the uses of its fields, variants and methods.
- Imports alone are not uses, and neither is what tests do.
- Only the crate root is held to this. A module below it may own a type its children implement.

There is no exception: the item moves to the module that owns the concept, or to one of its own, and the root
re-exports what is the crate's API.

## Direct imports

| Rule | Requirement |
| --- | --- |
| `direct_import` | Inside a module, a private import names an item where it is defined; from outside, by the module's re-export. |

A re-export is the way into the module that holds it, and is not for the module's own use. So where the import
stands decides the path, not what happens to be visible: if a module around the definition, but not around the
import, re-exports the item to there, the import takes a re-export, else the defining module. For example, if
`order` re-exports `domain::Order`, `order::service` imports `super::domain::Order` and a sibling of `order`
imports `crate::order::Order`, also when `domain` is open. `excess_visibility` then closes `domain`.

If several modules around the definition re-export the item, any of them will do. One the import cannot see does
not count. The crate root is around every import, so its re-exports are for other crates.

Each name in a group is checked separately. A local `as` alias is fine. Tests, glob imports, macros,
generated imports, explicit re-exports and paths written outside a `use` are outside this rule.

Only the configuration compiled is seen, so modules that differ by platform or feature share one name, with
`#[path]` when they are files (`#[cfg(unix)] #[path = "sys/unix.rs"] mod os;`). The direct path is then the
same in each. There is no exception.

## Foreign re-exports

| Rule | Requirement |
| --- | --- |
| `foreign_reexport` | A `use` that is not private names only what its module or the modules inside it define, or a crate from outside the workspace. |

A re-export makes a module look like the owner of a name. That is what a parent is to its children, so
a module, and the crate root for the whole crate, hands on what is defined inside it. Anything else is
named where it is defined:

- A module does not re-export an item of a sibling or of a module above it. The item is judged by where
  it is defined, so going through another re-export changes nothing.
- No crate re-exports an item of another workspace crate, the root included. Its users depend on the
  owning crate and name it there, which keeps the manifests the true dependency graph and shows a
  dependency in the wrong direction. This holds for derives too: users depend on the macro crate.
- A crate from outside the workspace may be re-exported from any module. A framework crate hands on the
  types its API needs, in the module they belong to, so callers get one version and no dependency of
  their own.

`pub(crate) use` and other restricted forms count like `pub use`; a private `use` is an import. Tests,
and declarations a macro writes, are not checked.

Exception: `// lint: expect(foreign_reexport)` directly above the declaration, or above the name inside
a `use` list. It is reported when the rule would not report the declaration.

## Track caller

| Rule | Requirement |
| --- | --- |
| `track_caller_fn_value` | A `#[track_caller]` function is called, not passed as a function value. |

`#[track_caller]` is a hidden argument the compiler fills in at each call it can see. A function passed as a value,
`.map_err(Exception::from)`, is called from inside the library that takes it, through a signature with no room
for that argument, so the location it records is a line of the standard library. `Exception` takes its location
this way, and nothing in its design can close the gap: `?` needs the `From` impl, and any function can be named.

The function is called where it is written instead:

- A conversion to `Exception` is `?`, which is `Ok(value?)` at the end of a function, or
  `.map_err(|e| exception!(source = e, ".."))`, which also says what failed.
- Anything else is a closure. Clippy's `redundant_closure` judges a trait method by its declaration and asks for
  the value back (`|e| Exception::from(e)`, `|e| e.into()`), so there it is excused with `#[expect]`.

How it is read:

- The function is the one the compiler resolved, also outside the workspace: `From::from` is judged by the impl
  it stands for, and `Option::unwrap` passed to `map` is reported like any other.
- std's `Into::into` only hands the caller on, so it is judged by the `From::from` behind it: `.map(Into::into)`
  is reported when that impl is `#[track_caller]`.
- Where the impl is not known, in generic code, the declaration decides.
- Checked under a member's `src`; tests, and code a macro writes, are not.

There is no exception; one of the forms above always works.
