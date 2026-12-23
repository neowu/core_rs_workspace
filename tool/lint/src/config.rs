pub struct LintConfig {
    /// Maximum lines per Rust source file, not counting top-level `#[cfg(test)]` items.
    pub max_file_lines: usize,
    /// Maximum levels of `if`, `match` and loops nested in a function.
    pub max_nesting: usize,
    /// Member directories, relative to the workspace root, of the e2e test crates: only they have dev-dependencies
    /// and `#[e2e_test]` tests.
    pub e2e_tests: Vec<&'static str>,
    /// Maximum lines of a comment.
    pub max_comment_lines: usize,
    /// Maximum lines of code in a closure or `async` block.
    pub max_closure_lines: usize,
}

impl Default for LintConfig {
    fn default() -> Self {
        Self { max_file_lines: 500, max_nesting: 3, e2e_tests: Vec::new(), max_comment_lines: 2, max_closure_lines: 50 }
    }
}
