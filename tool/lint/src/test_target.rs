use std::path::PathBuf;

use super::diagnostic::Diagnostic;
use super::diagnostic::Rule;
use super::workspace::Workspace;

const INTEGRATION_TEST_OUTSIDE_E2E: Rule = Rule {
    name: "integration_test_outside_e2e",
    help: &[
        "only an e2e test crate, a member under a directory `LintConfig::e2e_tests` names, has integration tests",
        "(`tests/`, `[[test]]`). Move the test to one, or make it a unit test in `#[cfg(test)] mod tests` if it",
        "only needs its own crate. There is no exception.",
    ],
};

/// Test targets as Cargo reports them, so `[[test]] path` is seen wherever it points.
pub(super) fn check(workspace: &Workspace, e2e_tests: &[&str]) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    for member in &workspace.members {
        if e2e_tests.iter().any(|directory| member.path.starts_with(directory)) {
            continue;
        }
        for target in member.package.targets.iter().filter(|target| target.kind.iter().any(|kind| kind == "test")) {
            let path = target.src_path.strip_prefix(&workspace.root).unwrap_or(&target.src_path);
            diagnostics.push(Diagnostic {
                path: PathBuf::from(path),
                line: 1,
                column: 1,
                rule: INTEGRATION_TEST_OUTSIDE_E2E,
                message: format!(
                    "integration test `{}` is in `{}`, which is not an e2e test crate; move it to one",
                    target.name, member.package.name
                ),
            });
        }
    }
    diagnostics
}
