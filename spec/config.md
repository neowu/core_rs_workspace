# `load_config!` / `EnvString` design

Code: [`lib/framework/src/config.rs`](../lib/framework/src/config.rs) · sibling:
[`lib/framework/src/asset.rs`](../lib/framework/src/asset.rs) · consumers:
[`log_processor_rs/src/main.rs`](../app/log_processor_rs/src/main.rs),
[`log_collector/src/main.rs`](../app/log_collector/src/main.rs),
[`demo/src/lib.rs`](../app/demo/src/lib.rs)

Startup config is a JSON file deserialized into an app-owned struct. The file is the only source of
the document: a deployment that needs a different config mounts its own file over the one in the
image (GKE ConfigMap / Secret volume at `assets/conf.json` next to the binary). There is no
whole-document override through an environment variable.

`EnvString` (`"env:NAME"`) overlays single string fields from the environment, for *secrets* that
must not be in git or the image.

## Resolution order

```rust
let exe_path = current_exe().expect("cannot get current exe path");
LOAD_ENV.call_once(|| load_env(&exe_path, manifest_dir));

let config_path = resolve_config_path(&exe_path, path, manifest_dir);
let json = read_to_string(&config_path).unwrap_or_else(|err| panic!(".."));
```

1. `.env` next to the current exe, else next to `CARGO_MANIFEST_DIR` in **debug builds only** —
   loaded first, so `env:` references resolve. First match wins; the two are never merged.
2. `path` resolved next to the current exe (`exe_path.with_file_name(path)`).
3. `path` joined onto `CARGO_MANIFEST_DIR`, **debug builds only**.

`current_exe()` is resolved once and shared by steps 1 and 2, so a single process cannot disagree
with itself about where "next to the exe" is.

**The manifest branch is `if cfg!(debug_assertions)`.** Release images copy assets next to the binary —
`COPY --from=builder /usr/src/app/log_processor_rs/assets /opt/app/assets` in
[`Dockerfile`](../app/log_processor_rs/Dockerfile) — so step 2 is the only file path that ever runs
in production. A release binary never reads a source-tree path that does not exist in the image.

## Why a macro

`env!("CARGO_MANIFEST_DIR")` has to expand in the **calling** crate. Expanded inside `framework` it
would yield `lib/framework`, and every app's dev-mode config lookup would point at the framework
crate. That is the entire reason `load_config!` is a macro wrapping `__load_config` rather than a
plain function.

## The path is a relative fragment, not a path

`path` is resolved against **two different bases** (steps 2 and 3). That makes "relative" a
precondition, not a preference. An absolute path breaks both bases in different ways:
`PathBuf::join` silently discards the base, so step 3 would "work" and step 2 would produce
something incoherent. `PathBuf` in the signature would invite exactly that. The precondition is
currently unchecked — see *Known gaps*.

`path` and `manifest_dir` are `&str`, not `&'static str`. The macro only ever feeds them literals,
so the `'static` bound constrained nothing reachable while blocking tests from passing a temp dir.
This also matches `asset::__resolve`.

## `.env` is loaded first

It used to load lazily, inside the source-folder branch. Hoisting it to the top of `__load_config`
makes `env:` references resolve the same way regardless of *which* branch supplied the document.

Release builds read it too. The file is looked up next to the exe — the same directory deployment
already has to populate with `assets/` — so this stays exe-relative and there is still no chance of
picking up a stray `.env` from whatever the working directory happens to be. Only the
`CARGO_MANIFEST_DIR` fallback is debug-only, since that path does not exist in an image.

`.env` is loaded **once per process**, by the first `load_config!` call, guarded by a `std::sync::Once`.
An app typically has several `load_config!` lines, and re-reading the same file for each one is
pure noise. The consequence: the `manifest_dir` of that first call decides which source-folder
`.env` is used; later calls from other crates do not load their own.

A missing `.env` is not an error; it just means nothing to load. That is the opposite of the config
itself, where nothing found is fatal, and the asymmetry is deliberate: a config is required to
start, whereas `.env` is an overlay that a properly-provisioned deployment may not need at all.

**Values in `.env` overwrite variables already present in the process environment.** Last writer
wins, and `.env` is the last writer. This keeps debug and release behaviour identical, but it means
a `.env` shipped next to the exe silently outranks anything the platform injected — so ship one only
when that is what you want.

The parser is deliberately minimal: line-based, `#` comments and blank lines skipped, first `=`
splits, both sides trimmed, and a line without `=` panics. No quoting, escapes, `export` prefix or
multi-line values.

`env::set_var` is `unsafe` in edition 2024. It is sound here only because config loading happens on
the startup thread before any other thread exists to read the environment. That is an invariant of
"call this once at startup", enforced by convention rather than by the type system.

## `EnvString`

```rust
let raw = String::deserialize(deserializer)?;
let resolved = if let Some(key) = raw.strip_prefix("env:") {
    env::var(key).map_err(|err| de::Error::custom(format!("failed to load from env, env={key}, err={err}")))?
} else {
    raw
};
```

- **The JSON value stays a plain string.** Not a tagged enum, not `{ "env": "NAME" }`. The document
  shape is identical whether a value is literal or environment-sourced, so a field can move from
  one to the other without touching the struct — which is what makes the same `conf.json` usable in
  dev with inline values and in production with `env:` references.
- **Resolution happens at deserialize time**, so a missing variable is a startup failure naming the
  variable (`failed to load from env, env=SLACK_TOKEN, ..`) rather than an empty credential
  discovered on first use.
- **In-band tagging costs one thing**: a literal that genuinely starts with `env:` cannot be
  expressed. No such value exists in these configs, and the escape hatch — typing the field as
  `String` — is always available.
- `Deref<Target = String>`, `Display` and `From<EnvString> for String` cover use; `Debug` forwards
  to `Display`, which means it prints the **resolved** value. See *Known gaps*.

A field is `EnvString` only if it should accept `env:`. Typing a field `String` while its JSON value
is `"env:FOO"` is not an error anywhere — the app just gets the literal string `env:FOO`.

## Failure model: panic, not `Result`

Every failure here is fatal by construction: the function runs once, before the app exists, and no
caller could do anything with an error but exit. Panicking keeps the signature `-> T`, so call sites
read `let config: AppConfig = load_config!("assets/conf.json");` with no `?` in `main`'s prologue and
no `Result` threading through setup. Messages carry the resolved config path *and* the exe path, so a
bad image layout is diagnosable from container logs alone:

```
config not found, path=/opt/app/assets/conf.json, exe=/opt/app/log_processor_rs
```

## Invariants

- **Called once, at startup, before any other thread runs.** Required for `env::set_var` soundness.
- **The config file is the only source of the document**; deployments override it by mounting a file.
- **Release builds read only next to the exe.** The `CARGO_MANIFEST_DIR` fallback is debug-only;
  `.env` itself is now read in both profiles.
- **`.env` overwrites the process environment**, rather than filling in only what is unset.
- **Deployment must place `assets/` beside the binary**, per each app's `Dockerfile`.
- **The config JSON is echoed to stdout** by `console!` before parsing, deliberately — it is the
  only record of what a revision actually started with.

## Tests

`lib/framework/src/config.rs` covers each branch and the two behaviours that are easy to regress:

| test | pins |
|---|---|
| `load_config_from_source_folder` | debug manifest branch |
| `load_config_with_missing_file` | panics with `config not found` |
| `load_config_resolves_dev_env` | an `env:` reference in the config file resolves from `.env` |
| `load_env_from_exe_path` | the exe-dir branch, i.e. the one that has to work in release |
| `load_env_prefers_exe_path_over_source_folder` | first match wins; the two files are not merged |
| `load_env_overrides_existing_var` | `.env` beats an already-set process variable |
| `load_env_with_missing_file` | a missing `.env` is not fatal |
| `load_env_with_invalid_line` | panics with `invalid env line` |

Tests pass a per-test temp dir as `manifest_dir`, which is why the `'static` bound had to go.

## Known gaps

1. **Secrets can reach stdout.** `console!("config:\n{json}")` prints the whole document. With
   `env:` references the secrets stay out of it, but a mounted file with inline credentials lands
   in the log pipeline. Convention only.
2. **`EnvString`'s `Debug` prints the resolved value**, and every `AppConfig` derives `Debug`. Any
   `{config:?}` — none exists today — would dump credentials.
3. **The relative-path precondition is unchecked.** Since `path` is always a literal, a
   `const { assert!(..) }` in the macro could reject an absolute path at compile time for free.
4. **`asset_path!` duplicates the resolution** with the same precondition, the opposite argument
   order, and its own `current_exe()` call (`__resolve(manifest_dir, path)` vs
   `resolve_config_path(exe_path, path, manifest_dir)`). They should share one function.
5. **No test for release-build behaviour.** `cargo test` is a debug build, so the `cfg`'d-out
   branches are never exercised as they ship. Partly mitigated for `.env`: the `load_env_*` tests
   call `load_env` directly with a synthetic exe path, so the exe-dir logic release depends on is
   covered even though the `cfg` arms themselves are not.
6. **Nothing places `.env` into an image.** No `Dockerfile` copies one into the runtime stage, so
   the release path above is currently unused in deployment. Adding it needs care: neither
   `.dockerignorefile` nor `.gcloudignore` excludes `.env`, and app `.env` files hold real
   credentials, so a broad `COPY` would bake secrets into a published image. Prefer a mounted
   config file plus `EnvString`.
