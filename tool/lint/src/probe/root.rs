use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::PathBuf;

use super::Sources;
use super::Unit;
use super::in_src;
use super::position;
use crate::diagnostic::Diagnostic;
use crate::diagnostic::Rule;

const CRATE_ROOT_USE: Rule = Rule {
    name: "crate_root_use",
    help: &[
        "the crate root is short wiring above every module, so a module that uses an item it defines closes a circle",
        "`module_cycle` cannot see. Move the item to the module that owns the concept, or to one of its own such as",
        "`state`. If it is orchestration, return the outcome to the root instead of calling back into it. The root",
        "re-exports what is the crate's API. There is no exception.",
    ],
};

/// `crate_root_use`: no module uses what the crate root defines. A type or trait is reported once, with the uses of
/// its fields, variants and methods.
pub(super) fn check(units: &[Unit], sources: &Sources<'_>) -> Vec<Diagnostic> {
    // by where the item is, the modules directly under the root that use it
    let mut items: BTreeMap<(&str, usize, usize), (&str, BTreeSet<&str>)> = BTreeMap::new();
    for unit in units.iter().filter(|unit| !unit.test) {
        // a module on the way to an item may only re-export it, a catch-all arm names nothing, and an imported name
        // can also stand for an item that is not used
        let uses =
            unit.uses.iter().filter(|used| !used.import && !matches!(used.kind.as_str(), "through" | "wildcard"));
        for used in uses.filter(|used| used.to_module.as_deref() == Some("") && !used.module.is_empty()) {
            let key = used.whole.as_ref().unwrap_or(&used.to);
            let Some(place) = position(key).filter(|(file, ..)| in_src(sources, file)) else { continue };
            let module = used.module.split("::").next().unwrap_or_default();
            items.entry(place).or_insert_with(|| (key, BTreeSet::new())).1.insert(module);
        }
    }
    items
        .into_iter()
        .map(|((file, line, column), (key, modules))| {
            let modules = modules.into_iter().collect::<Vec<_>>().join("`, `");
            let message =
                format!("`{}` of the crate root is used by `{modules}`; move it to a module", sources.name_at(key));
            Diagnostic::at(PathBuf::from(file), (line, column), CRATE_ROOT_USE, message)
        })
        .collect()
}
