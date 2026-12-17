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
use crate::workspace::Manifest;

const UNUSED_PUB: Rule = Rule {
    name: "unused_pub",
    help: &[
        "the `pub` of a library's item, module or field is used by another library or binary of the workspace.",
        "Tests, examples and benches are not callers. Remove what nothing uses, with the tests that only exist",
        "for it, and narrow what only its own crate uses. If it is API for callers outside the workspace, put",
        "`// lint: expect(unused_pub) <reason>` directly above it; on a struct, enum or trait that covers its",
        "fields, variants and items.",
    ],
};

const EXCESS_VISIBILITY: Rule = Rule {
    name: "excess_visibility",
    help: &[
        "inside its crate an item, module or field is no more visible than its uses need: `pub(crate)` only if",
        "another module uses it, a unit test included. A binary exports nothing, so nothing in it is `pub`.",
        "Narrow it as the warning says; there is no exception.",
    ],
};

/// Marks API for callers outside the workspace, the one reason to be `pub` that the workspace cannot show.
pub(super) const API: &str = "lint: expect(unused_pub)";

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
    /// Its crate is a library, whose `pub` other crates can use.
    library: bool,
    /// Marked as API for other workspaces.
    api: bool,
    /// Its visibility is not to be narrowed: marked, or called by the compiler.
    keep: bool,
    /// A `pub` item of a library that the workspace should use.
    exported: bool,
    /// The widest place it is used from by a caller, or by a unit test of its crate.
    used: Level,
    /// The widest place it is used from by a test, example or bench of another crate.
    tested_from: Level,
    /// Its crate is an e2e test crate, which is all test code, so tests are its callers.
    support: bool,
    /// Used by a caller, as something other than itself and `use` declarations.
    real: bool,
    /// Used so by what is no caller.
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

    /// Its `pub` is for other crates, so `unused_pub` decides it, and a marker can keep it.
    fn outward(&self) -> bool {
        self.declared == Level::Public && self.library
    }

    /// An item nothing uses is left to rustc's `dead_code`, which sees no field, module or `pub` item of a binary.
    fn checked(&self) -> bool {
        self.live || self.unseen() || (self.declared == Level::Public && !self.library)
    }

    /// How to narrow it to what its uses need, with its `pub use` declarations.
    fn narrowing(&self, needed: Level, visibility: &str) -> String {
        let (place, change) = match needed {
            Level::Private => ("module", format!("remove `{visibility}`")),
            Level::Crate | Level::Public => ("crate", "change it to `pub(crate)`".to_owned()),
        };
        let mut fix = if self.tested_from > needed {
            format!("is used outside its {place} only by tests or examples, which justify no `pub`; {change}")
        } else {
            format!("is not used outside its {place}; {change}")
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
        !self.keep && !self.unused() && self.checked()
    }
}

/// `unused_pub` and `excess_visibility` for the items, modules and fields under each member's `src`, from where the
/// compiler found them used.
pub(super) fn check(units: &[Unit], sources: &Sources<'_>, e2e_tests: &[&str]) -> Vec<Diagnostic> {
    let (mut items, index) = declared_items(units, sources, e2e_tests);

    // a name in an interface must be as visible as the interface, or rustc's `private_interfaces` fires
    let mut interfaces: Vec<(&str, usize)> = Vec::new();
    // by item, the modules that `pub use` it
    let mut handed: Vec<(usize, &str)> = Vec::new();
    for unit in units {
        // a test, example or bench is no caller, and neither is an e2e test crate, which is all test
        let e2e = sources.member(&unit.root).is_some_and(|member| is_e2e(member, e2e_tests));
        let caller = unit.ships(sources) && !e2e;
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
            let counted = caller || item.support;
            // a unit test holds visibility inside its crate; whether the item is used is left to callers
            if counted || unit.root == item.root {
                item.used = item.used.max(level);
            } else {
                item.tested_from = item.tested_from.max(level);
            }
            let direct = !used.import && !used.own;
            item.real |= direct && counted;
            item.tested |= direct && !counted;
            item.live |= direct && !unit.test;
            // a module on the way to what a `pub use` names is not re-exported
            let reexport = used.reexport && used.kind != "through" && unit.root == item.root;
            if reexport && !item.reexports.contains(&(used.file.as_str(), used.line)) {
                item.reexports.push((&used.file, used.line));
                handed.push((id, &used.module));
            }
            // only its own crate holds an item to an interface; another crate is a caller or it is not
            if let Some(interface) = &used.interface
                && unit.root == item.root
            {
                interfaces.push((interface, id));
            }
        }
    }
    keep_api_modules(&mut items, &handed);
    let needed = needed_levels(&items, &index, &interfaces);

    // a marker on a struct also keeps its fields `pub`, so one of them is enough to need it
    let fields = items.iter().zip(&needed);
    let fields = fields.filter(|(item, needed)| item.def.kind == "field" && item.outward() && **needed < item.declared);
    let open_fields: HashSet<&str> = fields.filter_map(|(item, _)| item.def.owner.as_deref()).collect();

    let mut unused = Vec::new();
    let mut excess = Vec::new();
    let mut unfulfilled = Vec::new();
    for (item, needed) in items.iter().zip(needed) {
        let Def { file, kind, name, line, column, .. } = item.def;
        let report = |rule, message| Diagnostic::at(PathBuf::from(file), (*line, *column), rule, message);
        let owner = item.def.owner.as_deref().and_then(|owner| index.get(owner)).map(|owner| &items[*owner]);
        let is_unused = item.unused() && !(item.part() && owner.is_some_and(Item::unused));
        let is_excess = !is_unused && !item.part() && needed < item.declared && item.checked();
        if item.api {
            let covering = owner.filter(|owner| owner.api && owner.outward());
            let problem = if !item.outward() {
                Some("does nothing, it marks the `pub` of a library".to_owned())
            } else if let Some(owner) = covering {
                Some(format!("is not needed, the one on {} `{}` covers it", owner.def.kind, owner.def.name))
            } else if !is_unused && !is_excess && !open_fields.contains(item.def.key.as_str()) {
                Some("is not needed".to_owned())
            } else {
                None
            };
            if let Some(problem) = problem {
                let message = format!("`// {API}` on {kind} `{name}` {problem}; remove the comment");
                unfulfilled.push(report(UNFULFILLED, message));
            }
        }
        if is_unused && !item.api {
            let what = match owner {
                Some(owner) if item.part() => format!("{kind} `{name}` of pub {} `{}`", owner.def.kind, owner.def.name),
                _ => format!("pub {kind} `{name}`"),
            };
            let found = if item.tested { "is only used by tests or examples" } else { "is not used in the workspace" };
            unused.push(report(UNUSED_PUB, format!("{what} {found}; remove it, or mark it with `// {API}`")));
        } else if is_excess && !item.keep {
            let visibility = written(sources.text(file), item.def);
            let fix = item.narrowing(needed, &visibility);
            if item.outward() {
                let message = format!("`{visibility}` {kind} `{name}` {fix}, or mark it with `// {API}`");
                unused.push(report(UNUSED_PUB, message));
            } else {
                excess.push(report(EXCESS_VISIBILITY, format!("`{visibility}` {kind} `{name}` {fix}")));
            }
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
fn declared_items<'a>(
    units: &'a [Unit],
    sources: &Sources<'_>,
    e2e_tests: &[&str],
) -> (Vec<Item<'a>>, HashMap<&'a str, usize>) {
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
                library,
                api: marked(API),
                keep: entry_point,
                exported: declared == Level::Public
                    && library
                    && !matches!(def.kind.as_str(), "field" | "module")
                    && !entry_point,
                used: Level::Private,
                tested_from: Level::Private,
                support: is_e2e(member, e2e_tests),
                real: false,
                tested: false,
                live: false,
                reexports: Vec::new(),
            });
        }
    }
    for id in 0..items.len() {
        // an item marked as API keeps `pub`, and so do its `pub` fields, its variants and its trait items
        let api = |item: &Item<'_>| item.api && item.outward();
        let owner = items[id].def.owner.as_deref().and_then(|owner| index.get(owner));
        let open = items[id].declared == Level::Public && owner.is_some_and(|owner| api(&items[*owner]));
        let part = items[id].part();
        items[id].keep |= api(&items[id]) || open || part;
        // what is unused with its enum or trait is reported there
        let owned = owner.is_none_or(|owner| !items[*owner].api && items[*owner].exported);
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
        if item.outward() && item.api && item.def.owner.is_none() {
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

fn is_e2e(member: &Manifest, e2e_tests: &[&str]) -> bool {
    e2e_tests.iter().any(|directory| member.path.starts_with(directory))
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
