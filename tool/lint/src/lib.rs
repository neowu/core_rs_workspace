use std::env;
use std::error::Error;
use std::io;
use std::io::Write as _;
use std::path::Path;
use std::process::Command;
use std::process::ExitCode;

mod closure;
mod comment;
mod diagnostic;
mod error_code;
mod field_name;
mod file_length;
mod item_order;
mod lexer;
mod macro_use;
mod multiline_string;
mod nesting;
mod probe;
mod source;
mod stateful_display;
mod test_module;
mod test_target;
mod workspace;
mod workspace_dependencies;

const USAGE: &str = "Usage: cargo lint [--custom-only]";

pub struct LintConfig {
    /// Maximum lines per Rust source file, not counting top-level `#[cfg(test)]` items.
    pub max_file_lines: usize,
    /// Maximum levels of `if`, `match` and loops nested in a function.
    pub max_nesting: usize,
    /// Member directories, relative to the workspace root, whose tests stand for the callers of a public API:
    /// what only they use counts as used. Without it, an item only tests use is reported as unused.
    pub api_tests: Vec<&'static str>,
    /// Member directories, relative to the workspace root, of the e2e test crates: only they have dev-dependencies
    /// and integration tests.
    pub e2e_tests: Vec<&'static str>,
    /// Maximum lines of a comment.
    pub max_comment_lines: usize,
    /// Maximum lines of code in a closure or `async` block.
    pub max_closure_lines: usize,
}

impl Default for LintConfig {
    fn default() -> Self {
        Self {
            max_file_lines: 500,
            max_nesting: 3,
            api_tests: Vec::new(),
            e2e_tests: Vec::new(),
            max_comment_lines: 2,
            max_closure_lines: 50,
        }
    }
}

/// Entry point for the workspace's lint binary, which must be started by `cargo run` from a workspace member,
/// e.g. through the alias `lint = "run --quiet -p xtask -- lint"`.
pub fn run(config: &LintConfig) -> Result<ExitCode, Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        writeln!(io::stdout(), "{USAGE}")?;
        return Ok(ExitCode::SUCCESS);
    }
    let Some(("lint", options)) = args.split_first().map(|(command, options)| (command.as_str(), options)) else {
        return Err(USAGE.into());
    };
    let mut custom_only = false;
    for option in options {
        match option.as_str() {
            "--custom-only" => custom_only = true,
            _ => return Err(format!("unknown option `{option}`\n{USAGE}").into()),
        }
    }
    lint(config, custom_only)
}

/// Read at runtime, since a library compiled from a git checkout cannot rely on its own build environment.
fn cargo() -> Command {
    Command::new(env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
}

fn lint(config: &LintConfig, custom_only: bool) -> Result<ExitCode, Box<dyn Error>> {
    let workspace = workspace::load()?;
    for (name, directories) in [("api_tests", &config.api_tests), ("e2e_tests", &config.e2e_tests)] {
        for directory in directories {
            if !workspace.members.iter().any(|member| member.path.starts_with(directory)) {
                return Err(format!("{name}: no workspace member is under `{directory}`").into());
            }
        }
    }
    let mut diagnostics = workspace_dependencies::check(&workspace, &config.e2e_tests);
    diagnostics.extend(test_target::check(&workspace, &config.e2e_tests));
    diagnostics.extend(source::check(&workspace, config)?);
    diagnostics.extend(probe::check(&workspace, &config.api_tests)?);
    // every rule is a warning, as the workspace's clippy rules are, and warnings fail the command
    let custom_ok = diagnostics.is_empty();
    {
        let mut stderr = io::stderr().lock();
        for diagnostic in &diagnostics {
            writeln!(stderr, "{diagnostic}\n")?;
        }
        if !diagnostics.is_empty() {
            writeln!(stderr, "{} custom lint warning(s)", diagnostics.len())?;
        }
        let mut explained = Vec::new();
        for diagnostic in &diagnostics {
            let rule = diagnostic.rule;
            if !explained.contains(&rule.name) {
                explained.push(rule.name);
                writeln!(stderr, "\nhelp[{}]:", rule.name)?;
                for line in rule.help {
                    writeln!(stderr, "  {line}")?;
                }
            }
        }
    }
    let clippy_ok = custom_only || clippy_command(&workspace.root).args(["--", "-D", "warnings"]).status()?.success();
    Ok(if custom_ok && clippy_ok { ExitCode::SUCCESS } else { ExitCode::FAILURE })
}

fn clippy_command(root: &Path) -> Command {
    let mut command = cargo();
    command.args(["clippy", "--workspace", "--all-targets"]).current_dir(root);
    command
}
