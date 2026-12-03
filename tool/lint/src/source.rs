use std::error::Error;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use super::diagnostic::Diagnostic;
use super::file_length;
use super::test_module;
use super::workspace::Workspace;

/// Checks `.rs` files under each member's `src`, so build scripts, integration tests, benches and examples are exempt.
/// Files that fail to parse are skipped; the compiler reports those.
pub(super) fn check(workspace: &Workspace, max_lines: usize) -> Result<Vec<Diagnostic>, Box<dyn Error>> {
    let mut diagnostics = Vec::new();
    for member in &workspace.members {
        let Some(package_dir) = member.absolute_path.parent() else { continue };
        let mut files = Vec::new();
        rust_files(&package_dir.join("src"), &mut files)?;
        for file in files {
            let source = fs::read_to_string(&file)?;
            let Ok(ast) = syn::parse_file(&source) else { continue };
            let mut findings = test_module::check(&source, &ast);
            findings.extend(file_length::check(&source, &ast, max_lines));
            for finding in findings {
                diagnostics.push(Diagnostic {
                    path: file.strip_prefix(&workspace.root).unwrap_or(&file).to_path_buf(),
                    line: finding.line,
                    column: finding.column,
                    rule: finding.rule,
                    message: finding.message,
                });
            }
        }
    }
    diagnostics.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(diagnostics)
}

fn rust_files(dir: &Path, files: &mut Vec<PathBuf>) -> Result<(), Box<dyn Error>> {
    if !dir.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            rust_files(&path, files)?;
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
    Ok(())
}
