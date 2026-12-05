use std::collections::BTreeMap;
use std::collections::BTreeSet;

use semver::VersionReq;
use toml_edit::Document;
use toml_edit::Item;
use toml_edit::TableLike;

use super::diagnostic::Diagnostic;
use super::diagnostic::Rule;
use super::workspace::Manifest;
use super::workspace::Workspace;

const INHERIT_WORKSPACE_DEPENDENCY: Rule = Rule {
    name: "inherit_workspace_dependency",
    help: &[
        "a package the root `[workspace.dependencies]` declares is inherited with `workspace = true`, adding",
        "features or `optional` as needed, not declared again in the member.",
    ],
};

const DUPLICATE_DEPENDENCY: Rule = Rule {
    name: "duplicate_dependency",
    help: &[
        "a package more than one member declares moves to the root `[workspace.dependencies]`, and each",
        "member inherits it with `workspace = true`.",
    ],
};

const UNUSED_WORKSPACE_DEPENDENCY: Rule =
    Rule { name: "unused_workspace_dependency", help: &["no member inherits this root declaration; remove it."] };

const UNSHARED_WORKSPACE_DEPENDENCY: Rule = Rule {
    name: "unshared_workspace_dependency",
    help: &[
        "the root `[workspace.dependencies]` holds only what two or more members share. Move the declaration,",
        "with its version and features, into the one member that uses it. Path dependencies on workspace",
        "members, and packages a root `[patch]` overrides, are exempt.",
    ],
};

const WILDCARD_DEPENDENCY: Rule = Rule {
    name: "wildcard_dependency",
    help: &["a registry dependency specifies a version other than `*`. Path and git dependencies are exempt."],
};

const DEV_DEPENDENCY: Rule = Rule {
    name: "dev_dependency",
    help: &[
        "only an e2e test crate, a member under a directory `LintConfig::e2e_tests` names, has dev-dependencies.",
        "A unit test uses what its crate depends on anyway; move a test that needs more to an e2e test crate,",
        "and remove the dev-dependency.",
    ],
};

const SECTIONS: [&str; 3] = ["dependencies", "dev-dependencies", "build-dependencies"];

pub(super) fn check(workspace: &Workspace, e2e_tests: &[&str]) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    for member in &workspace.members {
        if e2e_tests.iter().any(|directory| member.path.starts_with(directory)) {
            continue;
        }
        for (name, dependency) in dependencies(&member.document, &["dev-dependencies"]) {
            diagnostics.push(member.diagnostic(
                dependency,
                DEV_DEPENDENCY,
                format!(
                    "`{name}` is a dev-dependency of `{}`, which is not an e2e test crate; move the tests that need it to one",
                    member.package.name
                ),
            ));
        }
    }

    let root_manifest = &workspace.manifest;
    let root_dependencies: Vec<(&str, &Item)> = root_manifest
        .document
        .get("workspace")
        .and_then(|item| item.get("dependencies"))
        .and_then(Item::as_table_like)
        .map_or_default(|table| table.iter().collect());
    let root_packages: BTreeMap<&str, &str> =
        root_dependencies.iter().map(|(name, dependency)| (package_name(name, dependency), *name)).collect();

    // root key -> members inheriting it; package -> direct member declarations
    let mut inherited: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    let mut direct: BTreeMap<&str, Vec<(&Manifest, &Item)>> = BTreeMap::new();
    for member in &workspace.members {
        for (name, dependency) in dependencies(&member.document, &SECTIONS) {
            if dependency.get("workspace").and_then(Item::as_bool) == Some(true) {
                // cargo rejects one the root does not declare, before the lint runs
                inherited.entry(name).or_default().insert(&member.package.name);
                continue;
            }
            let package = package_name(name, dependency);
            if let Some(root_name) = root_packages.get(package) {
                diagnostics.push(member.diagnostic(
                    dependency,
                    INHERIT_WORKSPACE_DEPENDENCY,
                    format!("`{package}` is declared in [workspace.dependencies] as `{root_name}`; inherit it with `workspace = true`"),
                ));
            } else {
                direct.entry(package).or_default().push((member, dependency));
            }
            check_wildcard(member, name, dependency, &mut diagnostics);
        }
    }

    for (package, declarations) in &direct {
        let members: BTreeSet<&str> = declarations.iter().map(|(member, _)| member.package.name.as_str()).collect();
        if members.len() > 1 {
            let members = members.iter().map(|member| format!("`{member}`")).collect::<Vec<_>>().join(", ");
            for (member, dependency) in declarations {
                diagnostics.push(member.diagnostic(
                    dependency,
                    DUPLICATE_DEPENDENCY,
                    format!("`{package}` is declared by {members}; move it to [workspace.dependencies] and inherit it with `workspace = true`"),
                ));
            }
        }
    }

    let member_names: BTreeSet<&str> = workspace.members.iter().map(|member| member.package.name.as_str()).collect();
    let patched = patched_packages(&root_manifest.document);
    for (name, dependency) in &root_dependencies {
        check_wildcard(root_manifest, name, dependency, &mut diagnostics);
        // the root may list every workspace crate, however many members use it
        if dependency.get("path").is_some() && member_names.contains(package_name(name, dependency)) {
            continue;
        }
        let members = inherited.get(name).map_or_default(|members| members.iter().collect::<Vec<_>>());
        // a [patch] entry is a root-level use, so a single member inheriting it is enough
        if let [member] = members.as_slice()
            && !patched.contains(package_name(name, dependency))
        {
            diagnostics.push(root_manifest.diagnostic(
                dependency,
                UNSHARED_WORKSPACE_DEPENDENCY,
                format!(
                    "workspace dependency `{name}` is only inherited by `{member}`; declare it in that member instead"
                ),
            ));
        } else if members.is_empty() {
            diagnostics.push(root_manifest.diagnostic(
                dependency,
                UNUSED_WORKSPACE_DEPENDENCY,
                format!("workspace dependency `{name}` is not inherited by any member"),
            ));
        }
    }

    diagnostics.sort_by(|left, right| {
        (&left.path, left.line, left.column, left.rule.name).cmp(&(
            &right.path,
            right.line,
            right.column,
            right.rule.name,
        ))
    });
    diagnostics
}

/// Dependency declarations in the sections, including target-specific ones.
fn dependencies<'a>(document: &'a Document<String>, sections: &[&str]) -> Vec<(&'a str, &'a Item)> {
    let mut tables: Vec<&dyn TableLike> = vec![document.as_table()];
    if let Some(targets) = document.get("target").and_then(Item::as_table_like) {
        tables.extend(targets.iter().filter_map(|(_, target)| target.as_table_like()));
    }
    tables
        .into_iter()
        .flat_map(|table| sections.iter().filter_map(|section| table.get(section).and_then(Item::as_table_like)))
        .flat_map(TableLike::iter)
        .collect()
}

/// Packages overridden by any `[patch.<source>]` table in the root manifest.
fn patched_packages(document: &Document<String>) -> BTreeSet<&str> {
    let Some(sources) = document.get("patch").and_then(Item::as_table_like) else {
        return BTreeSet::new();
    };
    sources
        .iter()
        .filter_map(|(_, source)| source.as_table_like())
        .flat_map(TableLike::iter)
        .map(|(name, dependency)| package_name(name, dependency))
        .collect()
}

fn package_name<'a>(name: &'a str, dependency: &'a Item) -> &'a str {
    dependency.get("package").and_then(Item::as_str).unwrap_or(name)
}

fn check_wildcard(manifest: &Manifest, name: &str, dependency: &Item, diagnostics: &mut Vec<Diagnostic>) {
    if dependency.get("path").is_some() || dependency.get("git").is_some() {
        return;
    }
    let version = dependency.as_str().or_else(|| dependency.get("version").and_then(Item::as_str));
    if version.is_none_or(|version| VersionReq::parse(version).is_ok_and(|req| req == VersionReq::STAR)) {
        diagnostics.push(manifest.diagnostic(
            dependency,
            WILDCARD_DEPENDENCY,
            format!("registry dependency `{name}` must specify a version other than `*`"),
        ));
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::path::PathBuf;

    use toml_edit::Document;

    use super::super::diagnostic::Diagnostic;
    use super::super::workspace::Manifest;
    use super::super::workspace::Package;
    use super::super::workspace::Workspace;
    use super::check;

    fn manifest(name: &str, path: &str, source: &str) -> Manifest {
        Manifest {
            path: PathBuf::from(path),
            absolute_path: PathBuf::from("/fixture").join(path),
            package: Package {
                id: format!("path+file:///fixture#{name}"),
                name: name.to_owned(),
                manifest_path: PathBuf::from("/fixture").join(path),
                targets: Vec::new(),
                dependencies: Vec::new(),
            },
            document: Document::parse(source.to_owned()).expect("valid fixture"),
        }
    }

    fn run(root: &str, members: &[&str]) -> Vec<Diagnostic> {
        run_with(root, members, &["m0", "m1"])
    }

    fn run_with(root: &str, members: &[&str], e2e_tests: &[&str]) -> Vec<Diagnostic> {
        let workspace = Workspace {
            root: PathBuf::from("/fixture"),
            target_directory: PathBuf::from("/fixture/target"),
            manifest: manifest("xtask", "Cargo.toml", root),
            members: members
                .iter()
                .enumerate()
                .map(|(index, source)| manifest(&format!("m{index}"), &format!("m{index}/Cargo.toml"), source))
                .collect(),
        };
        check(&workspace, e2e_tests)
    }

    fn rules(diagnostics: &[Diagnostic]) -> Vec<&str> {
        diagnostics.iter().map(|diagnostic| diagnostic.rule.name).collect()
    }

    #[test]
    fn rejects_dev_dependencies_outside_e2e_tests() {
        let diagnostics = run_with(
            "",
            &[
                "[dependencies]\nown = \"1\"\n[dev-dependencies]\nfirst = \"1\"\n[target.'cfg(unix)'.dev-dependencies]\nsecond = \"1\"\n",
                "[dev-dependencies]\nthird = \"1\"\n",
            ],
            &["m1"],
        );
        assert_eq!(rules(&diagnostics), vec!["dev_dependency"; 2]);
        let first = diagnostics.first().expect("dev_dependency diagnostic");
        assert_eq!((first.path.as_path(), first.line, first.column), (Path::new("m0/Cargo.toml"), 4, 9));
        assert!(first.message.contains("`first`") && first.message.contains("`m0`"), "{}", first.message);
    }

    #[test]
    fn accepts_shared_root_and_member_own_dependencies() {
        let diagnostics = run(
            r#"
[workspace.dependencies]
shared = "1"
alias = { package = "actual-package", version = "1" }
local = { path = "local" }
"#,
            &[
                r#"
[dependencies]
shared.workspace = true
alias = { workspace = true, features = ["extra"], optional = true }
own = { version = "1", default-features = false }
local.workspace = true
[target.'cfg(unix)'.build-dependencies]
platform = "1"
"#,
                r#"
[dev-dependencies]
shared = { workspace = true }
local.workspace = true
remote = { git = "https://example.com/remote" }
[target.'cfg(unix)'.dependencies]
alias.workspace = true
local.workspace = true
sibling = { path = "../m0" }
"#,
            ],
        );
        assert!(diagnostics.is_empty(), "unexpected diagnostics: {:?}", rules(&diagnostics));
    }

    #[test]
    fn rejects_duplicate_direct_dependencies_across_members() {
        let diagnostics = run(
            "",
            &[
                "[dependencies]\nshared = \"1\"\nlocal = { path = \"../local\" }\n",
                "[dev-dependencies]\nrenamed = { package = \"shared\", version = \"1\" }\n[target.'cfg(unix)'.dependencies]\nlocal = { path = \"../local\" }\n",
            ],
        );
        assert_eq!(
            rules(&diagnostics),
            vec!["duplicate_dependency"; 4],
            "each duplicate declaration should be reported"
        );
        let first = diagnostics.first().expect("duplicate diagnostic");
        assert_eq!(first.path, PathBuf::from("m0/Cargo.toml"));
        assert_eq!((first.line, first.column), (2, 10), "diagnostic should point at the value");
        assert!(first.message.contains("`m0`, `m1`"), "message should list members: {}", first.message);
    }

    #[test]
    fn accepts_repeated_declarations_within_one_member() {
        let diagnostics = run(
            "",
            &[r#"
[target.'cfg(target_os = "linux")'.dependencies]
native = { version = "1", features = ["static"] }
[target.'cfg(target_os = "macos")'.dependencies]
native = { version = "1", features = ["dynamic"] }
"#],
        );
        assert!(diagnostics.is_empty(), "one member may declare a dependency per target");
    }

    #[test]
    fn requires_inheriting_root_declared_packages() {
        let diagnostics = run(
            "[workspace.dependencies]\nshared = \"1\"\nalias = { package = \"actual\", version = \"1\" }\n",
            &[
                "[dependencies]\nshared = \"1\"\nactual = \"1\"\n",
                "[dependencies]\nshared.workspace = true\nalias.workspace = true\n",
                "[dependencies]\nshared.workspace = true\nalias.workspace = true\n",
            ],
        );
        assert_eq!(rules(&diagnostics), vec!["inherit_workspace_dependency"; 2]);
        assert!(diagnostics.iter().any(|diagnostic| diagnostic.message.contains("as `alias`")));
    }

    #[test]
    fn reports_unused_and_unshared_root_dependencies() {
        let diagnostics = run(
            "[workspace.dependencies]\nunused = \"1\"\nsingle = \"1\"\nshared = \"1\"\n",
            &[
                "[dependencies]\nsingle.workspace = true\nshared.workspace = true\n[dev-dependencies]\nsingle.workspace = true\n",
                "[dependencies]\nshared.workspace = true\n",
            ],
        );
        assert_eq!(rules(&diagnostics), vec!["unused_workspace_dependency", "unshared_workspace_dependency"]);
        let unshared = diagnostics.get(1).expect("unshared diagnostic");
        assert!(unshared.message.contains("`single`") && unshared.message.contains("`m0`"));
    }

    #[test]
    fn exempts_workspace_crates_from_sharing_rules() {
        let diagnostics = run(
            "[workspace.dependencies]\nm0 = { path = \"m0\" }\nm1 = { path = \"m1\" }\n",
            &["[dependencies]\nm1.workspace = true\n", ""],
        );
        assert_eq!(rules(&diagnostics), Vec::<&str>::new());
    }

    #[test]
    fn accepts_patched_root_dependency_inherited_by_one_member() {
        let diagnostics = run(
            r#"
[workspace.dependencies]
async-process = "2"
renamed = { package = "async-io", version = "2" }
unpatched = "1"
[patch.crates-io]
async-process = { git = "https://example.com/async-process.git", rev = "abc" }
[patch."https://example.com/registry"]
async-io = { git = "https://example.com/async-io.git" }
"#,
            &["[dependencies]\nasync-process.workspace = true\nrenamed.workspace = true\nunpatched.workspace = true\n"],
        );
        assert_eq!(rules(&diagnostics), vec!["unshared_workspace_dependency"]);
        assert!(diagnostics.iter().all(|diagnostic| diagnostic.message.contains("`unpatched`")));
    }

    #[test]
    fn parses_multiline_inline_tables() {
        let diagnostics = run(
            "",
            &[r#"
[target.'cfg(windows)'.dependencies]
windows-sys = {
  version = "0.61",
  default-features = false,
  features = [
    "Win32_Foundation",
    "Win32_UI_Shell",
  ],
}
"#],
        );
        assert!(diagnostics.is_empty(), "unexpected diagnostics: {:?}", rules(&diagnostics));
    }

    #[test]
    fn rejects_wildcard_registry_versions_in_root_and_members() {
        let diagnostics = run(
            r#"[workspace.dependencies]
plain = "*"
inline = { version = "*" }
bounded = "1.*"
local = { path = "local" }
remote = { git = "https://example.com/remote", version = "*" }
"#,
            &[
                r#"[dependencies]
plain.workspace = true
inline.workspace = true
bounded.workspace = true
local.workspace = true
remote.workspace = true
equivalent = "x"
unversioned = { features = ["extra"] }
"#,
                "[dependencies]\nplain.workspace = true\ninline.workspace = true\nbounded.workspace = true\nlocal.workspace = true\nremote.workspace = true\n",
            ],
        );
        assert_eq!(
            rules(&diagnostics),
            vec!["wildcard_dependency"; 4],
            "only unrestricted registry requirements should fail"
        );
    }
}
