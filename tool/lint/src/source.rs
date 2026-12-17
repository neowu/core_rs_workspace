use std::error::Error;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use toml_edit::Document;

use super::LintConfig;
use super::closure;
use super::comment;
use super::diagnostic::Diagnostic;
use super::diagnostic::Finding;
use super::error_code;
use super::field_name;
use super::file_length;
use super::integration_test;
use super::item_order;
use super::lexer;
use super::macro_use;
use super::multiline_string;
use super::nesting;
use super::stateful_display;
use super::test_module;
use super::workspace::Workspace;

/// The syntax rules read `.rs` files under each member's `src`; some read tests, examples and benches too.
/// Files that fail to parse are left to the compiler.
pub(super) fn check(workspace: &Workspace, config: &LintConfig) -> Result<Vec<Diagnostic>, Box<dyn Error>> {
    let max_width = rustfmt_max_width(&workspace.root);
    let mut diagnostics = Vec::new();
    for member in &workspace.members {
        let Some(package_dir) = member.absolute_path.parent() else { continue };
        let e2e = config.e2e_tests.iter().any(|directory| member.path.starts_with(directory));
        for directory in ["src", "tests", "examples", "benches"] {
            let mut files = Vec::new();
            rust_files(&package_dir.join(directory), &mut files)?;
            for file in files {
                let source = fs::read_to_string(&file)?;
                let path = file.strip_prefix(&workspace.root).unwrap_or(&file);
                diagnostics.extend(
                    check_file(&source, &file, directory == "src", e2e, config, max_width).into_iter().map(|finding| {
                        Diagnostic {
                            path: path.to_path_buf(),
                            line: finding.line,
                            column: finding.column,
                            rule: finding.rule,
                            message: finding.message,
                        }
                    }),
                );
            }
        }
    }
    diagnostics.sort_by(|left, right| (&left.path, left.line).cmp(&(&right.path, right.line)));
    Ok(diagnostics)
}

fn check_file(
    source: &str,
    file: &Path,
    in_src: bool,
    e2e: bool,
    config: &LintConfig,
    max_width: usize,
) -> Vec<Finding> {
    let lexed = lexer::lex(source);
    let mut findings = comment::check(source, &lexed.comment, config.max_comment_lines, max_width);
    findings.extend(multiline_string::check(&lexed));
    let Ok(ast) = syn::parse_file(source) else { return findings };
    findings.extend(item_order::check(&ast));
    findings.extend(macro_use::check(&ast));
    if !e2e {
        findings.extend(integration_test::check(&ast));
    }
    if in_src {
        findings.extend(test_module::check(source, &ast));
        findings.extend(field_name::check(&ast));
        findings.extend(file_length::check(source, &ast, config.max_file_lines));
        findings.extend(nesting::check(&ast, config.max_nesting));
        findings.extend(closure::check(source, &ast, &lexed.comment, config.max_closure_lines));
        findings.extend(error_code::check(source, &ast, is_error_code_module(file)));
        findings.extend(stateful_display::check(&ast));
    }
    findings
}

/// `error_code.rs` or `error_code/mod.rs`.
fn is_error_code_module(file: &Path) -> bool {
    let module = if file.file_stem().is_some_and(|stem| stem == "mod") { file.parent() } else { Some(file) };
    module.and_then(Path::file_stem).is_some_and(|stem| stem == "error_code")
}

/// Comments are as wide as rustfmt keeps code, which does not wrap them: `max_width` of the root's rustfmt
/// config, or rustfmt's default.
fn rustfmt_max_width(root: &Path) -> usize {
    ["rustfmt.toml", ".rustfmt.toml"]
        .iter()
        .filter_map(|name| Document::parse(fs::read_to_string(root.join(name)).ok()?).ok())
        .find_map(|config| usize::try_from(config.get("max_width")?.as_integer()?).ok())
        .unwrap_or(120)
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
