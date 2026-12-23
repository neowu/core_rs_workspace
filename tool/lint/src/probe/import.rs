use std::collections::BTreeSet;
use std::path::PathBuf;

use super::Sources;
use super::Unit;
use super::in_src;
use crate::diagnostic::Diagnostic;
use crate::diagnostic::Rule;

const DIRECT_IMPORT: Rule = Rule {
    name: "direct_import",
    help: &["Import from the defining module when its path is accessible. Keep any local alias with `as`."],
};

pub(super) fn check(units: &[Unit], sources: &Sources<'_>) -> Vec<Diagnostic> {
    let mut imports = BTreeSet::new();
    for unit in units {
        for import in &unit.imports {
            if import.accessible && !import.direct && in_src(sources, &import.file) {
                imports.insert((&import.file, import.line, import.column, &import.path));
            }
        }
    }
    imports
        .into_iter()
        .map(|(file, line, column, path)| {
            let message = format!("import `crate::{path}` directly from its defining module");
            Diagnostic::at(PathBuf::from(file), (line, column), DIRECT_IMPORT, message)
        })
        .collect()
}
