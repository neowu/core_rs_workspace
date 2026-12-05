use std::collections::BTreeSet;
use std::path::PathBuf;

use super::Sources;
use super::Unit;
use super::in_src;
use crate::diagnostic::Diagnostic;
use crate::diagnostic::Rule;

const WILDCARD_MATCH: Rule = Rule {
    name: "wildcard_match",
    help: &[
        "a `match` on an enum of the workspace names its variants, so adding a variant makes the compiler",
        "point at the match. Replace the catch-all arm with the variants it covers. For a match about a few",
        "variants of a large enum, put `// lint: expect(wildcard_match) <reason>` directly above the arm.",
    ],
};

const EXPECT: &str = "lint: expect(wildcard_match)";

/// `wildcard_match`: a match on an enum of the workspace names its variants, so that adding one makes the compiler
/// point at every match to decide on.
pub(super) fn check(units: &[Unit], sources: &Sources<'_>) -> Vec<Diagnostic> {
    // a crate can be compiled more than once
    let mut arms: BTreeSet<(&str, usize, usize, &str)> = BTreeSet::new();
    for unit in units.iter().filter(|unit| !unit.test) {
        for used in unit.uses.iter().filter(|used| used.kind == "wildcard" && in_src(sources, &used.file)) {
            if !sources.marked(&used.file, used.line, used.line, EXPECT) {
                arms.insert((&used.file, used.line, used.column, &used.to));
            }
        }
    }

    let mut diagnostics = Vec::new();
    for (file, line, column, to) in arms {
        if sources.member(file).is_none() {
            continue;
        }
        let arm = sources.name_at(&format!("{file}:{line}:{column}"));
        let message = format!(
            "`{arm}` takes every variant added to enum `{}` later; name the variants, or mark it with `// {EXPECT}`",
            sources.name_at(to)
        );
        let position = (line, column);
        diagnostics.push(Diagnostic::at(PathBuf::from(file), position, WILDCARD_MATCH, message));
    }
    diagnostics
}
