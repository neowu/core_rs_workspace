use std::collections::BTreeSet;
use std::path::PathBuf;

use super::Import;
use super::Sources;
use super::Unit;
use super::in_src;
use crate::diagnostic::Diagnostic;
use crate::diagnostic::Rule;

const DIRECT_IMPORT: Rule = Rule {
    name: "direct_import",
    help: &[
        "a private `use` names an item of its crate where it is defined, unless a module around the definition, and",
        "not around the `use`, re-exports it: then by that re-export. Keep a local name with `as`. Modules that differ",
        "by platform or feature share one name, `#[cfg(unix)] #[path = \"sys/unix.rs\"] mod os;`, so the path is the",
        "same in each. There is no exception.",
    ],
};

/// `direct_import`: inside a module an item is named where it is defined, from outside by what the module re-exports.
pub(super) fn check(units: &[Unit], sources: &Sources<'_>) -> Vec<Diagnostic> {
    let mut imports = BTreeSet::new();
    for unit in units {
        for import in unit.imports.iter().filter(|import| in_src(sources, &import.file)) {
            if let Some(problem) = problem(import) {
                imports.insert((&import.file, import.line, import.column, problem));
            }
        }
    }
    imports
        .into_iter()
        .map(|(file, line, column, problem)| {
            Diagnostic::at(PathBuf::from(file), (line, column), DIRECT_IMPORT, problem)
        })
        .collect()
}

fn problem(import: &Import) -> Option<String> {
    let Import { path, named, reexports, .. } = import;
    match reexports.last() {
        None if named != path => Some(format!("import `crate::{path}` directly from its defining module")),
        Some(reexport) if !reexports.contains(named) => {
            Some(format!("import `crate::{path}` as re-exported, by `crate::{reexport}`"))
        }
        _ => None,
    }
}
