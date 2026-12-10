use std::collections::BTreeSet;
use std::path::PathBuf;

use super::Sources;
use super::Unit;
use super::in_src;
use crate::diagnostic::Diagnostic;
use crate::diagnostic::Rule;

const TRACK_CALLER_FN_VALUE: Rule = Rule {
    name: "track_caller_fn_value",
    help: &[
        "a `#[track_caller]` function reports the line that calls it, and passed as a value (`.map_err(f)`) it is",
        "called from inside the library that takes it. Call it where it is written. For a conversion to",
        "`Exception`: `?` (`Ok(value?)` at the end of a function), or",
        "`.map_err(|e| exception!(source = e, \"..\"))` to add a message. Else a closure; Clippy's",
        "`redundant_closure` asks for the value back when it wraps a trait method, and is expected there.",
    ],
};

/// `track_caller_fn_value`: a `#[track_caller]` function is called where it is written, since a function value
/// has no caller to report.
pub(super) fn check(units: &[Unit], sources: &Sources<'_>) -> Vec<Diagnostic> {
    // a crate can be compiled more than once
    let mut values: BTreeSet<(&str, usize, usize, &str)> = BTreeSet::new();
    for unit in units.iter().filter(|unit| !unit.test) {
        for value in unit.caller_values.iter().filter(|value| in_src(sources, &value.file)) {
            values.insert((&value.file, value.line, value.column, &value.name));
        }
    }

    let mut diagnostics = Vec::new();
    for (file, line, column, name) in values {
        let message = format!(
            "`{name}` is `#[track_caller]` and is passed as a value, so the caller it records is not this line; call \
             it in a closure, or use `?`"
        );
        let position = (line, column);
        diagnostics.push(Diagnostic::at(PathBuf::from(file), position, TRACK_CALLER_FN_VALUE, message));
    }
    diagnostics
}
