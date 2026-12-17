use std::collections::BTreeMap;
use std::path::Path;

use super::Sources;
use super::Unit;
use crate::diagnostic::Diagnostic;
use crate::diagnostic::Rule;
use crate::workspace::Manifest;
use crate::workspace_dependencies::dependencies;

const UNUSED_DEPENDENCY: Rule = Rule {
    name: "unused_dependency",
    help: &[
        "a dependency is used by the library or binary of its package, built without tests. Tests, examples and",
        "benches use what the crate depends on anyway: remove the dependency, or move what needs it to an e2e test",
        "crate. A dev-dependency, which only an e2e test crate has, is used by one of its targets. There is no",
        "exception; a dependency that only turns on a feature of another is named with `use name as _;`.",
    ],
};

#[derive(Default)]
struct Usage {
    /// Passed to a library or binary: a normal dependency. A dev-dependency only reaches the other targets.
    normal: bool,
    /// Used by a library or binary.
    shipped: bool,
    /// Used by any target.
    used: bool,
}

/// `unused_dependency`, from the dependencies cargo passed to each compilation and the ones its paths named.
pub(super) fn check(units: &[Unit], sources: &Sources<'_>) -> Vec<Diagnostic> {
    let mut packages: BTreeMap<&Path, (&Manifest, BTreeMap<&str, Usage>)> = BTreeMap::new();
    for unit in units {
        let Some(member) = sources.member(&unit.root) else { continue };
        let ships = unit.ships(sources);
        // a binary, test or example is passed the library of its own package
        let own = member.package.library_name();
        let (_, usages) = packages.entry(&member.path).or_insert_with(|| (member, BTreeMap::new()));
        for dependency in unit.externs.iter().filter(|dependency| Some(&dependency.name) != own.as_ref()) {
            let usage = usages.entry(&dependency.name).or_default();
            usage.normal |= ships;
            usage.shipped |= ships && dependency.used;
            usage.used |= dependency.used;
        }
    }

    let mut diagnostics = Vec::new();
    for (member, usages) in packages.values() {
        let package = &member.package.name;
        for (name, usage) in usages {
            let message = match (usage.normal, usage.shipped, usage.used) {
                (true, false, true) => format!(
                    "`{name}` is only used by the tests, examples or benches of `{package}`, which use what the crate depends on anyway; remove it, or move what needs it to an e2e test crate"
                ),
                (true, false, false) => format!("`{name}` is not used by `{package}`; remove it"),
                (false, _, false) => {
                    format!("dev-dependency `{name}` is not used by any target of `{package}`; remove it")
                }
                _ => continue,
            };
            let section = if usage.normal { "dependencies" } else { "dev-dependencies" };
            // the code names a dependency by its key, with `_` for `-`; one named by its own library name is not found
            let declared = dependencies(&member.document, &[section]);
            let declaration = declared.iter().find(|(key, _)| key.replace('-', "_") == **name);
            diagnostics.push(match declaration {
                Some((_, item)) => member.diagnostic(item, UNUSED_DEPENDENCY, message),
                None => Diagnostic { path: member.path.clone(), line: 1, column: 1, rule: UNUSED_DEPENDENCY, message },
            });
        }
    }
    diagnostics
}
