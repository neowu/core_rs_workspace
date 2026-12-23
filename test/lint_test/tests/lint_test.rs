use std::env;
use std::path::Path;
use std::process::Command;

/// Runs `cargo lint --custom-only` on the workspace in assets/ and compares `rule file:line:column message`, sorted.
#[test]
fn reports_what_the_compiler_resolved() {
    let assets = Path::new(env!("CARGO_MANIFEST_DIR")).join("assets");
    let output = Command::new(env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .args(["run", "--quiet", "-p", "xtask", "--", "lint", "--custom-only"])
        .env("CARGO_TARGET_DIR", Path::new(env!("CARGO_TARGET_TMPDIR")).join("lint_test"))
        .current_dir(assets)
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("custom lint warning(s)"), "{stderr}");
    let mut diagnostics = Vec::new();
    let mut lines = stderr.lines();
    while let Some(line) = lines.next() {
        if let Some((rule, text)) = line.strip_prefix("warning[").and_then(|warning| warning.split_once("]: ")) {
            let place = lines.next().and_then(|line| line.strip_prefix("  --> ")).unwrap();
            let text = text.split(", or mark").next().unwrap();
            diagnostics.push(format!("{rule} {place} {text}"));
        }
    }
    diagnostics.sort();

    assert_eq!(
        diagnostics,
        [
            "crate_root_use cycle/src/lib.rs:14:8 `Shared` of the crate root is used by `below`; move it to a module",
            "crate_root_use cycle/src/lib.rs:24:7 `LIMIT` of the crate root is used by `below`, `other`; move it to a module",
            "dev_dependency app/Cargo.toml:11:11 `support` is a dev-dependency of `app`, which is not an e2e test crate; move the tests that need it to one",
            "direct_import reexport/src/leaked.rs:8:16 import `crate::leaked::inner::Leaked` directly from its defining module",
            "direct_import reexport/src/other.rs:8:25 import `crate::open::inner::Opened` as re-exported, by `crate::open::Opened`",
            "direct_import reexport/src/own.rs:10:17 import `crate::own::inner::Kept` directly from its defining module",
            "direct_import reexport/src/own.rs:11:21 import `crate::own::inner::Kept` directly from its defining module",
            "excess_visibility app/src/main.rs:125:8 `pub` function `idle` is not used outside its module; remove `pub`",
            "excess_visibility reexport/src/leaked.rs:2:16 `pub(crate)` module `inner` is not used outside its module; remove `pub(crate)`",
            "excess_visibility visibility/src/a.rs:8:15 `pub(super)` function `three` is not used outside its module; remove `pub(super)`",
            "field_write app/src/main.rs:47:13 `add` changes `count`, `total` of `Counter` in 2 places (also line 48); move that into a method of `Counter`",
            "field_write app/src/main.rs:53:13 `append` changes `name` of `Counter` in 2 places (also line 54); move that into a method of `Counter`",
            "foreign_reexport reexport/src/lib.rs:7:24 `five` of workspace crate `visibility` is re-exported; its users depend on `visibility` and name it there",
            "foreign_reexport reexport/src/other.rs:2:21 `crate::other` re-exports `Kept` of `crate::own::inner`, which is not inside it; name it where it is defined",
            "foreign_reexport reexport/src/other.rs:3:28 `crate::other` re-exports `Kept` of `crate::own::inner`, which is not inside it; name it where it is defined",
            "foreign_reexport reexport/src/other.rs:4:24 `nine` of workspace crate `visibility` is re-exported; its users depend on `visibility` and name it there",
            "misplaced_item cycle/src/marked/a.rs:1:15 function `item` is used only in `crate::marked::b` and needs nothing private to `crate::marked::a`; move it there and it can be private",
            "misplaced_item cycle/src/marked/b.rs:1:15 function `item` is used only in `crate::marked::a` and needs nothing private to `crate::marked::b`; move it there and it can be private",
            "misplaced_item cycle/src/nested/x.rs:2:15 function `item` is used only in `crate::nested::y` and needs nothing private to `crate::nested::x`; move it there and it can be private",
            "misplaced_item cycle/src/pair/a.rs:1:15 function `item` is used only in `crate::pair::b` and needs nothing private to `crate::pair::a`; move it there and it can be private",
            "misplaced_item cycle/src/pair/b.rs:1:15 function `item` is used only in `crate::pair::a` and needs nothing private to `crate::pair::b`; move it there and it can be private",
            "misplaced_item cycle/src/tested/b.rs:1:15 function `item` is used only in `crate::tested::a` and needs nothing private to `crate::tested::b`; move it there and it can be private",
            "misplaced_item cycle/src/unneeded/b.rs:1:15 function `item` is used only in `crate::unneeded::a` and needs nothing private to `crate::unneeded::b`; move it there and it can be private",
            "misplaced_item visibility/src/a.rs:11:8 function `four` is used only in `crate::b` and needs nothing private to `crate::a`; move it there and it can be private",
            "misplaced_item visibility/src/place/helper.rs:2:15 function `lone` is used only in `crate::place::user` and needs nothing private to `crate::place::helper`; move it there and it can be private",
            "misplaced_item visibility/src/place/helper.rs:34:15 function `held` is used only in `crate::place::deep` and needs nothing private to `crate::place::helper`; move it there and it can be private",
            "module_cycle cycle/src/pair/b.rs:2:15 modules `a`, `b` in `crate::pair` use each other in a circle: `b` uses `a` (`item`, 1 mention(s), cycle/src/pair/b.rs:2), `a` uses `b` (`item`, 2 mention(s), cycle/src/pair/a.rs:2); cut one of the uses",
            "module_cycle cycle/src/triangle/a.rs:2:15 modules `a`, `b`, `c` in `crate::triangle` use each other in a circle: `a` uses `b` (`item`, 1 mention(s), cycle/src/triangle/a.rs:2), `b` uses `a` (`item`, 2 mention(s), cycle/src/triangle/b.rs:4); cut one of the uses",
            "track_caller_fn_value app/src/main.rs:106:15 `located` is `#[track_caller]` and is passed as a value, so the caller it records is not this line; call it in a closure, or use `?`",
            "track_caller_fn_value app/src/main.rs:111:40 `Into::into` is `#[track_caller]` and is passed as a value, so the caller it records is not this line; call it in a closure, or use `?`",
            "unfulfilled_lint_expectations app/src/main.rs:84:12 `// lint: expect(wildcard_match)` is not directly above a catch-all arm of a match on an enum of the workspace, so it does nothing; remove it",
            "unfulfilled_lint_expectations cycle/src/unneeded/a.rs:3:15 `// lint: expect(module_cycle)` is not needed, the use is not part of a circle; remove the comment",
            "unfulfilled_lint_expectations reexport/src/own.rs:6:16 `// lint: expect(foreign_reexport)` is not needed; remove the comment",
            "unfulfilled_lint_expectations visibility/src/a.rs:29:8 `// lint: expect(unused_pub)` on function `eight` is not needed; remove the comment",
            "unfulfilled_lint_expectations visibility/src/a.rs:72:15 `// lint: expect(unused_pub)` on function `seventeen` does nothing, it marks the `pub` of a library; remove the comment",
            "unfulfilled_lint_expectations visibility/src/a.rs:77:9 `// lint: expect(unused_pub)` on field `first` is not needed, the one on struct `Open` covers it; remove the comment",
            "unfulfilled_lint_expectations visibility/src/parts/inner.rs:10:5 `// lint: expect(unused_pub)` on variant `Named` is not needed; remove the comment",
            "unfulfilled_lint_expectations visibility/src/place/helper.rs:24:15 `// lint: expect(misplaced_item)` on function `excused` is not needed; remove the comment",
            "unfulfilled_lint_expectations visibility/src/state.rs:26:4 `// lint: enforce(field_write)` is not directly above a struct other modules can use, so it does nothing; remove it",
            "unfulfilled_lint_expectations visibility/src/state.rs:33:4 `// lint: expect(unused_pub)` is not directly above an item or field the rule checks, so it does nothing; remove it",
            "unknown_lints visibility/src/state.rs:31:4 `// lint: allow(unused_pub)` names no rule; there are `expect(unused_pub)`, `expect(misplaced_item)`, `expect(module_cycle)`, `enforce(field_write)`, `expect(wildcard_match)`, `expect(foreign_reexport)`",
            "unknown_lints visibility/src/state.rs:32:4 `// lint: expect(unused_code)` names no rule; there are `expect(unused_pub)`, `expect(misplaced_item)`, `expect(module_cycle)`, `enforce(field_write)`, `expect(wildcard_match)`, `expect(foreign_reexport)`",
            "unused_dependency cycle/Cargo.toml:9:1 `visibility` is only used by the tests, examples or benches of `cycle`, which use what the crate depends on anyway; remove it, or move what needs it to an e2e test crate",
            "unused_dependency e2e/Cargo.toml:12:9 dev-dependency `cycle` is not used by any target of `e2e`; remove it",
            "unused_pub support/src/support.rs:2:8 pub function `fixture` is only used by tests or examples; remove it",
            "unused_pub support/src/support.rs:4:8 pub function `spare` is not used in the workspace; remove it",
            "unused_pub visibility/src/a.rs:11:8 `pub` function `four` is not used outside its crate; change it to `pub(crate)`",
            "unused_pub visibility/src/a.rs:15:12 `pub` struct `Shown` is used outside its crate only by tests or examples, which justify no `pub`; change it to `pub(crate)`",
            "unused_pub visibility/src/a.rs:23:8 pub function `six` is not used in the workspace; remove it",
            "unused_pub visibility/src/a.rs:26:8 pub function `seven` is only used by tests or examples; remove it",
            "unused_pub visibility/src/a.rs:2:8 `pub` function `one` is not used outside its module; remove `pub`",
            "unused_pub visibility/src/a.rs:38:8 `pub` function `eleven` is used outside its crate only by tests or examples, which justify no `pub`; change it to `pub(crate)`",
            "unused_pub visibility/src/a.rs:41:8 pub function `twelve` is not used in the workspace; remove it",
            "unused_pub visibility/src/a.rs:69:8 `pub` function `sixteen` is not used outside its crate; change it to `pub(crate)`",
            "unused_pub visibility/src/extension.rs:1:9 `pub` module `deep` is not used outside its module; remove `pub`",
            "unused_pub visibility/src/parts.rs:2:9 `pub` module `inner` is not used outside its module; remove `pub`",
            "unused_pub visibility/src/parts/inner.rs:14:26 `pub` field `1` is not used outside its module; remove `pub`",
            "unused_pub visibility/src/parts/inner.rs:26:8 trait method `skip` of pub trait `Source` is not used in the workspace; remove it",
            "unused_pub visibility/src/parts/inner.rs:30:12 `pub` struct `Local` is not used outside its crate; change it to `pub(crate)`, also in its `pub use` at visibility/src/parts.rs:7",
            "unused_pub visibility/src/parts/inner.rs:6:5 variant `Unused` of pub enum `Kind` is not used in the workspace; remove it",
            "wildcard_match app/src/main.rs:61:9 `_` takes every variant added to enum `Kind` later; name the variants",
            "wildcard_match app/src/main.rs:69:9 `rest` takes every variant added to enum `Kind` later; name the variants",
        ]
    );

    // each reported rule is explained once, so the reader does not need the lint source
    for diagnostic in &diagnostics {
        let rule = diagnostic.split(' ').next().unwrap();
        assert_eq!(stderr.matches(&format!("\nhelp[{rule}]:\n")).count(), 1, "{rule}\n{stderr}");
    }
}
