use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Write as _;
use std::path::Path;
use std::path::PathBuf;

use super::Def;
use super::Sources;
use super::UNFULFILLED;
use super::Unit;
use super::within;
use crate::diagnostic::Diagnostic;
use crate::diagnostic::Rule;
use crate::workspace::Workspace;

const UNUSED_PUB: Rule = Rule {
    name: "unused_pub",
    help: &[
        "a `pub` item of a library is used by code that is not a test somewhere in the workspace. Remove it,",
        "with the tests that only exist for it. If it is API for callers outside the workspace, put",
        "`// lint: expect(unused_pub) <reason>` directly above it; on an enum or trait that covers its",
        "variants and items.",
    ],
};

const EXCESS_VISIBILITY: Rule = Rule {
    name: "excess_visibility",
    help: &[
        "an item, module or field is no more visible than its uses need: `pub` only if another crate uses it,",
        "`pub(crate)` only if another module does. Narrow it as the warning says. If it is meant to be wider,",
        "put `// lint: expect(excess_visibility) <reason>` directly above it.",
    ],
};

const EXPECT_UNUSED: &str = "lint: expect(unused_pub)";
pub(super) const EXPECT_EXCESS: &str = "lint: expect(excess_visibility)";

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Level {
    Private,
    Crate,
    Public,
}

struct Item<'a> {
    def: &'a Def,
    /// The root file of its crate.
    root: &'a str,
    declared: Level,
    /// Marked as API for other workspaces, which nothing here uses.
    expect_unused: bool,
    /// Marked as meant to be more visible than its uses need.
    expect_excess: bool,
    /// Its visibility is not to be narrowed: marked, or called by the compiler.
    keep: bool,
    /// A `pub` item of a library that the workspace should use.
    exported: bool,
    /// The widest place it is used from.
    used: Level,
    /// Its crate is one others depend on only for their tests, so tests are its callers.
    support: bool,
    /// Used by something other than itself and `use` declarations, and other than a test that stands for no caller.
    real: bool,
    /// Used by such a test.
    tested: bool,
    /// Used so outside tests; an item only tests use is dead code once it is narrowed.
    live: bool,
    /// The file and line of each `pub use` of it in its crate, which rustc rejects once it is not `pub`.
    reexports: Vec<(&'a str, usize)>,
}

impl Item<'_> {
    /// A variant or an item of a trait, which is as visible as its enum or trait and can only be unused.
    fn part(&self) -> bool {
        matches!(self.def.kind.as_str(), "variant" | "trait method" | "trait constant")
    }

    /// Checked wherever it is used from, since rustc's `dead_code` does not see it.
    fn unseen(&self) -> bool {
        matches!(self.def.kind.as_str(), "field" | "module")
    }

    const fn unused(&self) -> bool {
        self.exported && !self.real
    }

    /// How to narrow it to what its uses need, with its `pub use` declarations.
    fn narrowing(&self, needed: Level, visibility: &str) -> String {
        let mut fix = match needed {
            Level::Private => format!("is not used outside its module; remove `{visibility}`"),
            Level::Crate | Level::Public => "is not used outside its crate; change it to `pub(crate)`".to_owned(),
        };
        if !self.reexports.is_empty() {
            let places: Vec<String> = self.reexports.iter().map(|(file, line)| format!("{file}:{line}")).collect();
            write!(fix, ", also in its `pub use` at {}", places.join(", ")).expect("write to string");
        }
        fix
    }

    /// Reported when it is more visible than its uses need, so what its interface names can be narrowed with it.
    /// Any other item stays as visible as declared, and rustc holds the names in its interface to that.
    fn narrowed(&self) -> bool {
        !self.keep && !self.unused() && (self.live || self.unseen())
    }
}

/// `unused_pub` and `excess_visibility` for the items, modules and fields under each member's `src`, from where the
/// compiler found them used.
pub(super) fn check(units: &[Unit], sources: &Sources<'_>, api_tests: &[&str]) -> Vec<Diagnostic> {
    let (mut items, index) = declared_items(units, sources);

    // a name in an interface must be as visible as the interface, or rustc's `private_interfaces` fires
    let mut interfaces: Vec<(&str, usize)> = Vec::new();
    // by item, the modules that `pub use` it
    let mut handed: Vec<(usize, &str)> = Vec::new();
    for unit in units {
        let member = sources.member(&unit.root);
        let api_test =
            member.is_some_and(|member| api_tests.iter().any(|directory| member.path.starts_with(directory)));
        // a catch-all arm does not name the enum
        for used in unit.uses.iter().filter(|used| used.kind != "wildcard") {
            let Some(&id) = index.get(used.to.as_str()) else { continue };
            let item = &mut items[id];
            let level = if unit.root != item.root {
                Level::Public
            } else if within(&used.module, &item.def.module) {
                Level::Private
            } else {
                Level::Crate
            };
            item.used = item.used.max(level);
            let direct = !used.import && !used.own;
            let counted = !unit.test || api_test || item.support;
            item.real |= direct && counted;
            item.tested |= direct && !counted;
            item.live |= direct && !unit.test;
            // a module on the way to what a `pub use` names is not re-exported
            let reexport = used.reexport && used.kind != "through" && unit.root == item.root;
            if reexport && !item.reexports.contains(&(used.file.as_str(), used.line)) {
                item.reexports.push((&used.file, used.line));
                handed.push((id, &used.module));
            }
            if let Some(interface) = &used.interface {
                interfaces.push((interface, id));
            }
        }
    }
    keep_api_modules(&mut items, &handed);
    let needed = needed_levels(&items, &index, &interfaces);

    let mut unused = Vec::new();
    let mut excess = Vec::new();
    let mut unfulfilled = Vec::new();
    for (item, needed) in items.iter().zip(needed) {
        let Def { file, kind, name, line, column, .. } = item.def;
        let report = |rule, message| Diagnostic::at(PathBuf::from(file), (*line, *column), rule, message);
        let not_needed = |marker| format!("`// {marker}` on {kind} `{name}` is not needed; remove the comment");
        let owner = item.def.owner.as_deref().and_then(|owner| index.get(owner)).map(|owner| &items[*owner]);
        let is_unused = item.unused() && !(item.part() && owner.is_some_and(Item::unused));
        // an item nothing uses is left to rustc's `dead_code`
        let is_excess = !is_unused && !item.part() && needed < item.declared && (item.live || item.unseen());
        if item.expect_unused && !is_unused {
            unfulfilled.push(report(UNFULFILLED, not_needed(EXPECT_UNUSED)));
        }
        if item.expect_excess && !is_excess {
            unfulfilled.push(report(UNFULFILLED, not_needed(EXPECT_EXCESS)));
        }
        if is_unused && !item.expect_unused {
            let fix = format!("remove it, or mark it with `// {EXPECT_UNUSED}`");
            let what = match owner {
                Some(owner) if item.part() => format!("{kind} `{name}` of pub {} `{}`", owner.def.kind, owner.def.name),
                _ => format!("pub {kind} `{name}`"),
            };
            let found = if item.tested { "is only used by tests" } else { "is not used in the workspace" };
            unused.push(report(UNUSED_PUB, format!("{what} {found}; {fix}")));
        } else if is_excess && !item.keep {
            let visibility = written(sources.text(file), item.def);
            let fix = item.narrowing(needed, &visibility);
            let message = format!("`{visibility}` {kind} `{name}` {fix}, or mark it with `// {EXPECT_EXCESS}`");
            excess.push(report(EXCESS_VISIBILITY, message));
        }
    }
    for diagnostics in [&mut unused, &mut excess, &mut unfulfilled] {
        diagnostics.sort_by(|left, right| (&left.path, left.line).cmp(&(&right.path, right.line)));
    }
    unused.extend(excess);
    unused.extend(unfulfilled);
    unused
}

/// The items, modules and fields under each member's `src`, as declared and marked, with where each is by key.
fn declared_items<'a>(units: &'a [Unit], sources: &Sources<'_>) -> (Vec<Item<'a>>, HashMap<&'a str, usize>) {
    let support = test_support(sources.workspace);
    let mut items: Vec<Item<'_>> = Vec::new();
    let mut index: HashMap<&str, usize> = HashMap::new();
    for unit in units.iter().filter(|unit| !unit.test) {
        for def in &unit.defs {
            let Some(member) = sources.member(&def.file) else { continue };
            let Some(src) = member.path.parent().map(|dir| dir.join("src")) else { continue };
            if index.contains_key(def.key.as_str()) || !Path::new(&def.file).starts_with(&src) {
                continue;
            }
            let declared = if def.visibility == "pub" { Level::Public } else { Level::Crate };
            let marked = |marker| sources.marked(&def.file, def.item_line, def.line, marker);
            // the compiler calls the functions at the root of a proc macro crate
            let entry_point = member.package.proc_macro() && def.kind == "function" && def.module.is_empty();
            let library = member.package.library_root() == Some(&sources.workspace.root.join(&unit.root));
            index.insert(&def.key, items.len());
            items.push(Item {
                def,
                root: &unit.root,
                declared,
                expect_unused: marked(EXPECT_UNUSED),
                expect_excess: marked(EXPECT_EXCESS),
                keep: entry_point,
                exported: declared == Level::Public
                    && library
                    && !matches!(def.kind.as_str(), "field" | "module")
                    && !entry_point,
                used: Level::Private,
                support: support.contains(member.path.as_path()),
                real: false,
                tested: false,
                live: false,
                reexports: Vec::new(),
            });
        }
    }
    for id in 0..items.len() {
        // API for other workspaces keeps its fields open too, and all of its variants and trait items
        let api = |item: &Item<'_>| item.declared == Level::Public && item.expect_unused;
        let owner = items[id].def.owner.as_deref().and_then(|owner| index.get(owner));
        let open = items[id].declared == Level::Public && owner.is_some_and(|owner| api(&items[*owner]));
        let part = items[id].part();
        items[id].keep |= items[id].expect_excess || api(&items[id]) || open || part;
        // what is unused with its enum or trait is reported there
        let owned = owner.is_none_or(|owner| !items[*owner].expect_unused && items[*owner].exported);
        items[id].exported &= !part || owned;
    }
    (items, index)
}

/// What each item needs when it is not kept: where it is used from, and what the interfaces naming it need.
fn needed_levels(items: &[Item<'_>], index: &HashMap<&str, usize>, interfaces: &[(&str, usize)]) -> Vec<Level> {
    let mut required: Vec<Level> =
        items.iter().map(|item| if item.narrowed() { item.used.min(item.declared) } else { item.declared }).collect();
    // the interface of an item that is reported is taken at the visibility it needs, not the one it declares, so
    // one run reports a whole chain
    loop {
        let mut changed = false;
        for (interface, id) in interfaces {
            let level = match *interface {
                "pub" => Level::Public,
                "crate" => Level::Crate,
                // an item that is not recorded is private
                key => index.get(key).map_or(Level::Private, |owner| required[*owner]),
            };
            let level = level.min(items[*id].declared);
            if required[*id] < level {
                required[*id] = level;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }

    // what each item needs when it is not kept, to tell whether its marker excuses anything
    let mut needed: Vec<Level> = items.iter().map(|item| item.used.min(item.declared)).collect();
    for (interface, id) in interfaces {
        let level = match *interface {
            "pub" => Level::Public,
            "crate" => Level::Crate,
            key => index.get(key).filter(|owner| *owner != id).map_or(Level::Private, |owner| required[*owner]),
        };
        needed[*id] = needed[*id].max(level.min(items[*id].declared));
    }
    needed
}

/// API for other workspaces is reached through the modules above it, or above its `pub use`, which stay open.
/// `handed` is, by item, the modules that `pub use` it.
fn keep_api_modules(items: &mut [Item<'_>], handed: &[(usize, &str)]) {
    let mut paths: Vec<(&str, &str)> = Vec::new();
    for (id, item) in items.iter().enumerate() {
        // a field, variant or trait item is reached through its owner
        let marked = item.def.owner.is_none() && (item.expect_unused || item.expect_excess);
        if item.declared == Level::Public && marked {
            let before = paths.len();
            paths.extend(handed.iter().filter(|(to, _)| *to == id).map(|(_, module)| (item.root, *module)));
            if paths.len() == before {
                paths.push((item.root, &item.def.module));
            }
        }
    }
    for item in items.iter_mut().filter(|item| item.def.kind == "module") {
        let module = [item.def.module.as_str(), item.def.name.as_str()];
        let module = module.iter().filter(|part| !part.is_empty()).copied().collect::<Vec<_>>().join("::");
        item.keep |= paths.iter().any(|(root, path)| *root == item.root && within(path, &module));
    }
}

/// The members others depend on only for their tests, by manifest path.
fn test_support(workspace: &Workspace) -> HashSet<&Path> {
    let mut only_dev: HashMap<&Path, bool> = HashMap::new();
    for member in &workspace.members {
        let own = member.absolute_path.parent();
        for dependency in &member.package.dependencies {
            // a crate may depend on itself for its tests, to turn on features
            if let Some(path) = dependency.path.as_deref().filter(|path| Some(*path) != own) {
                *only_dev.entry(path).or_insert(true) &= dependency.kind.as_deref() == Some("dev");
            }
        }
    }
    let members = workspace.members.iter();
    let depended =
        members.filter(|member| member.absolute_path.parent().is_some_and(|dir| only_dev.get(dir) == Some(&true)));
    depended.map(|member| member.path.as_path()).collect()
}

/// The visibility as written, which the probe gives only as `pub` or restricted.
pub(super) fn written(text: &str, def: &Def) -> String {
    let line = text.lines().nth(def.line - 1).unwrap_or_default();
    let before: String = line.chars().take(def.column).collect();
    let after: String = line.chars().skip(def.column).collect();
    let fallback = if def.visibility == "pub" { "pub" } else { "pub(crate)" };
    // a tuple field has no name; it is identified by where it starts, which is its visibility
    let rest = if after.starts_with("pub") {
        after.as_str()
    } else {
        let Some(start) = before.rfind("pub") else { return fallback.to_owned() };
        &before[start..]
    };
    match rest.find(')') {
        Some(end) if rest.starts_with("pub(") => rest[..=end].to_owned(),
        _ => "pub".to_owned(),
    }
}
