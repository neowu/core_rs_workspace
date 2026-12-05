use std::fmt;
use std::path::PathBuf;

/// A rule's name, and what it asks for and how it is excused: printed once per reported rule, so whoever reads a
/// warning in another workspace can act on it without this source.
#[derive(Clone, Copy)]
pub(super) struct Rule {
    pub(super) name: &'static str,
    /// One string per printed line.
    pub(super) help: &'static [&'static str],
}

pub(super) struct Diagnostic {
    /// Manifest or source file path relative to the workspace root, as rustc reports file names.
    pub(super) path: PathBuf,
    /// Line and character column, both from 1.
    pub(super) line: usize,
    pub(super) column: usize,
    pub(super) rule: Rule,
    pub(super) message: String,
}

/// What a rule that reads one source file reports, before it is placed in the workspace.
pub(super) struct Finding {
    pub(super) rule: Rule,
    pub(super) message: String,
    pub(super) line: usize,
    /// From 1.
    pub(super) column: usize,
}

impl Diagnostic {
    /// At a position the probe reports: line from 1, character column from 0.
    pub(super) const fn at(path: PathBuf, (line, column): (usize, usize), rule: Rule, message: String) -> Self {
        Self { path, line, column: column + 1, rule, message }
    }
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "warning[{}]: {}\n  --> {}:{}:{}",
            self.rule.name,
            self.message,
            self.path.display(),
            self.line,
            self.column
        )
    }
}
