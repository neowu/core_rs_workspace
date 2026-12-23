use std::collections::HashSet;
use std::env;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;

use serde::Deserialize;
use toml_edit::Document;
use toml_edit::Item;

use super::diagnostic::Diagnostic;
use super::diagnostic::Rule;

pub(super) struct Workspace {
    pub(super) root: PathBuf,
    pub(super) target_directory: PathBuf,
    pub(super) manifest: Manifest,
    pub(super) members: Vec<Manifest>,
}

pub(super) struct Manifest {
    /// Relative to the workspace root.
    pub(super) path: PathBuf,
    pub(super) absolute_path: PathBuf,
    /// The root manifest, having no package of its own, carries the one running the lint.
    pub(super) package: Package,
    pub(super) document: Document<String>,
}

#[derive(Clone, Deserialize)]
pub(super) struct Package {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) manifest_path: PathBuf,
    pub(super) targets: Vec<Target>,
}

#[derive(Clone, Deserialize)]
pub(super) struct Target {
    name: String,
    kind: Vec<String>,
    src_path: PathBuf,
}

impl Package {
    fn library(&self) -> Option<&Target> {
        let other = ["bin", "example", "test", "bench", "custom-build"];
        self.targets.iter().find(|target| !target.kind.iter().any(|kind| other.contains(&kind.as_str())))
    }

    /// The root file of its library, wherever `[lib] path` puts it.
    pub(super) fn library_root(&self) -> Option<&Path> {
        self.library().map(|target| target.src_path.as_path())
    }

    /// The name its other targets use its library by.
    pub(super) fn library_name(&self) -> Option<String> {
        self.library().map(|target| target.name.replace('-', "_"))
    }

    /// Whether the target with this root file is what the package ships: a library or binary, not a test,
    /// example or bench.
    pub(super) fn ships(&self, root: &Path) -> bool {
        let other = ["example", "test", "bench", "custom-build"];
        let mut targets = self.targets.iter().filter(|target| target.src_path == root);
        targets.any(|target| !target.kind.iter().any(|kind| other.contains(&kind.as_str())))
    }

    pub(super) fn proc_macro(&self) -> bool {
        self.targets.iter().any(|target| target.kind.iter().any(|kind| kind == "proc-macro"))
    }
}

impl Manifest {
    fn load(root: &Path, manifest_path: PathBuf, package: Package) -> Result<Self, Box<dyn Error>> {
        let source = fs::read_to_string(&manifest_path)?;
        let document = Document::parse(source).map_err(|error| format!("{}: {error}", manifest_path.display()))?;
        let path = manifest_path.strip_prefix(root).unwrap_or(&manifest_path).to_path_buf();
        Ok(Self { path, absolute_path: manifest_path, package, document })
    }

    pub(super) fn diagnostic(&self, item: &Item, rule: Rule, message: String) -> Diagnostic {
        let (line, column) = position(self.document.raw(), item.span().unwrap_or_default().start);
        Diagnostic { path: self.path.clone(), line, column, rule, message }
    }
}

/// 1-based line and character column of a byte offset.
fn position(source: &str, offset: usize) -> (usize, usize) {
    let prefix = source.get(..offset).unwrap_or_default();
    let line = prefix.bytes().filter(|byte| *byte == b'\n').count() + 1;
    let column = prefix.rsplit('\n').next().unwrap_or_default().chars().count() + 1;
    (line, column)
}

#[derive(Deserialize)]
struct Metadata {
    workspace_root: PathBuf,
    target_directory: PathBuf,
    workspace_members: HashSet<String>,
    packages: Vec<Package>,
}

pub(super) fn load() -> Result<Workspace, Box<dyn Error>> {
    // `cargo run` sets this at runtime to the lint binary's package, i.e. the wrapper member of the linted workspace.
    let runner_dir =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").ok_or("cargo lint must be started by `cargo run`")?);
    let runner_manifest = runner_dir.join("Cargo.toml");
    let output = cargo().args(["metadata", "--no-deps", "--format-version", "1"]).current_dir(&runner_dir).output()?;
    if !output.status.success() {
        return Err(format!("cargo metadata failed:\n{}", String::from_utf8_lossy(&output.stderr)).into());
    }
    let metadata: Metadata = serde_json::from_slice(&output.stdout)?;
    let root = metadata.workspace_root;
    let runner = metadata
        .packages
        .iter()
        .find(|package| package.manifest_path == runner_manifest)
        .ok_or_else(|| format!("{} is not a member of the workspace", runner_manifest.display()))?
        .clone();
    let manifest = Manifest::load(&root, root.join("Cargo.toml"), runner)?;
    let mut members = Vec::new();
    for package in metadata.packages {
        if metadata.workspace_members.contains(&package.id) {
            members.push(Manifest::load(&root, package.manifest_path.clone(), package)?);
        }
    }
    members.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(Workspace { root, target_directory: metadata.target_directory, manifest, members })
}

/// Read at runtime, since a library compiled from a git checkout cannot rely on its own build environment.
pub(super) fn cargo() -> Command {
    Command::new(env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
}
