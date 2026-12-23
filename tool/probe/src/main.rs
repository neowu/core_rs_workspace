//! A rustc driver that compiles a crate as rustc does and also writes what the compiler resolved: the items the
//! crate defines, every use of an item of the workspace, and which of its dependencies it used. It only extracts
//! facts; rules live in `lint`.
#![feature(rustc_private)]

extern crate rustc_driver;
extern crate rustc_hir;
extern crate rustc_interface;
extern crate rustc_middle;
extern crate rustc_span;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::env;
use std::fmt::Write as _;
use std::fs;
use std::mem;
use std::path::Path;
use std::path::PathBuf;
use std::process::ExitCode;

use rustc_driver::Callbacks;
use rustc_driver::Compilation;
use rustc_hir as hir;
use rustc_hir::HirId;
use rustc_hir::def::CtorOf;
use rustc_hir::def::DefKind;
use rustc_hir::def::Res;
use rustc_hir::def_id::CRATE_DEF_ID;
use rustc_hir::def_id::CrateNum;
use rustc_hir::def_id::DefId;
use rustc_hir::def_id::LOCAL_CRATE;
use rustc_hir::def_id::LocalDefId;
use rustc_hir::intravisit;
use rustc_hir::intravisit::Visitor;
use rustc_interface::interface::Compiler;
use rustc_middle::hir::nested_filter;
use rustc_middle::middle::codegen_fn_attrs::CodegenFnAttrFlags;
use rustc_middle::ty;
use rustc_middle::ty::Ty;
use rustc_middle::ty::TyCtxt;
use rustc_middle::ty::TypeckResults;
use rustc_middle::ty::adjustment::Adjust;
use rustc_middle::ty::adjustment::AutoBorrow;
use rustc_middle::ty::adjustment::AutoBorrowMutability;
use rustc_span::ExpnKind;
use rustc_span::FileName;
use rustc_span::MacroKind;
use rustc_span::Span;
use rustc_span::Symbol;
use rustc_span::sym;

fn main() -> ExitCode {
    let mut args: Vec<String> = env::args().collect();
    // as `RUSTC_WORKSPACE_WRAPPER`, cargo passes the path of rustc first
    if args.get(1).is_some_and(|arg| Path::new(arg).file_stem().is_some_and(|stem| stem == "rustc")) {
        args.remove(1);
    }
    if !args.iter().any(|arg| arg.starts_with("--sysroot")) {
        args.extend(["--sysroot".to_owned(), env!("PROBE_SYSROOT").to_owned()]);
    }
    // the workspace is linted on its own toolchain; warnings new to this one are not its concern
    if !args.iter().any(|arg| arg.starts_with("--cap-lints")) {
        args.push("--cap-lints=allow".to_owned());
    }
    let mut probe = Probe { externs: externs(&args) };
    rustc_driver::catch_with_exit_code(|| rustc_driver::compiler_entrypoint(&args, &mut probe))
}

/// The dependencies cargo passed with `--extern`, as the name the crate is used by and the name of the crate
/// behind it, which a renamed dependency tells apart. The crate is read from its file, `lib<crate>-<hash>`.
fn externs(args: &[String]) -> Vec<(String, String)> {
    let mut externs = Vec::new();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let value = if arg == "--extern" { args.next().map(String::as_str) } else { arg.strip_prefix("--extern=") };
        // `proc_macro` has no file, and options come first: `priv:name=path`
        let Some((name, path)) = value.and_then(|value| value.split_once('=')) else { continue };
        let name = name.rsplit(':').next().unwrap_or(name);
        let stem = Path::new(path).file_stem().and_then(|stem| stem.to_str()).unwrap_or_default();
        let stem = stem.strip_prefix("lib").unwrap_or(stem);
        let krate = stem.rsplit_once('-').map_or(stem, |(krate, _)| krate);
        externs.push((name.to_owned(), krate.to_owned()));
    }
    externs
}

struct Probe {
    externs: Vec<(String, String)>,
}

impl Callbacks for Probe {
    fn after_analysis<'tcx>(&mut self, _: &Compiler, tcx: TyCtxt<'tcx>) -> Compilation {
        if let (Some(out), Some(root)) = (env::var_os("PROBE_OUT"), env::var_os("PROBE_ROOT")) {
            write_facts(tcx, Path::new(&out), PathBuf::from(root), &self.externs);
        }
        Compilation::Continue
    }
}

/// One file per compilation, named as cargo names the artifact, so the reader can tell current files from stale.
fn write_facts(tcx: TyCtxt<'_>, out: &Path, root: PathBuf, externs: &[(String, String)]) {
    let name = tcx.crate_name(LOCAL_CRATE);
    if name.as_str().starts_with("build_script_") {
        return;
    }
    let mut collector = Collector {
        tcx,
        root,
        cwd: env::current_dir().expect("current directory"),
        test: tcx.sess.is_test_crate(),
        keys: HashMap::new(),
        types: Vec::new(),
        typeck: None,
        place: None,
        context: Context::default(),
        defs: Vec::new(),
        uses: BTreeMap::new(),
        imports: Vec::new(),
        reexports: Vec::new(),
        caller_values: Vec::new(),
    };
    let Some((crate_root, ..)) = collector.position(tcx.def_span(CRATE_DEF_ID)) else { return };
    for item in tcx.hir_free_items() {
        let def_id = item.owner_id.to_def_id();
        if matches!(tcx.def_kind(def_id), DefKind::Struct | DefKind::Enum | DefKind::Union)
            && let Some(position) = tcx.def_ident_span(def_id).and_then(|span| collector.position(span))
        {
            collector.types.push((position, def_id));
        }
    }
    collector.types.sort_by(|left, right| left.0.cmp(&right.0));
    tcx.hir_walk_toplevel_module(&mut collector);

    let mut json = format!("{{\"root\":{},\"test\":{},\"defs\":[", quote(&crate_root), collector.test);
    json.push_str(&collector.defs.join(","));
    json.push_str("],\"uses\":[");
    let uses: Vec<String> = collector.uses.iter().map(|(place, detail)| place.json(detail)).collect();
    json.push_str(&uses.join(","));
    json.push_str("],\"imports\":[");
    json.push_str(&collector.imports.join(","));
    json.push_str("],\"reexports\":[");
    json.push_str(&collector.reexports.join(","));
    json.push_str("],\"caller_values\":[");
    json.push_str(&collector.caller_values.join(","));
    json.push_str("],\"externs\":[");
    // a crate is loaded when a path names it; one that is only another dependency's dependency is not direct
    let loaded = |cnum: &&CrateNum| tcx.extern_crate(**cnum).is_some_and(|krate| krate.is_direct());
    let used: Vec<_> = tcx.crates(()).iter().filter(loaded).map(|cnum| tcx.crate_name(*cnum)).collect();
    let externs = externs.iter().map(|(name, krate)| {
        format!("{{\"name\":{},\"used\":{}}}", quote(name), used.iter().any(|used| used.as_str() == krate))
    });
    json.push_str(&externs.collect::<Vec<_>>().join(","));
    json.push_str("]}\n");
    fs::create_dir_all(out).expect("create facts directory");
    let file = out.join(format!("{name}{}.json", tcx.sess.opts.cg.extra_filename));
    fs::write(&file, json).unwrap_or_else(|error| panic!("write {}: {error}", file.display()));
}

/// What surrounds the code being visited; saved and reset at each item, since items nest inside bodies.
#[derive(Default, Clone)]
struct Context {
    in_body: bool,
    in_use: bool,
    /// In a `pub use`, which the item it names must stay `pub` for.
    reexport: bool,
    /// Directly inside a struct, where each field is an interface of its own.
    in_struct: Option<String>,
    in_trait_impl: bool,
    /// The self type of the enclosing impl.
    self_type: Option<String>,
    /// What the code outside bodies is the interface of: the key of an item or field, or a fixed `pub` or `crate`.
    interface: Option<String>,
    /// Enclosing items and the self type of enclosing impls; a use of one of them or of its fields is the item
    /// using itself.
    own: Vec<String>,
    /// In what a derive wrote, which names every variant; set when its constructions are copies, as `Clone`'s are.
    derive: Option<bool>,
    /// The innermost enclosing function, method, type, trait, constant or static.
    from: Option<String>,
}

/// A use, without the column, so a path whose segments resolve to the same item counts once.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    to: String,
    module: String,
    file: String,
    line: usize,
    member: bool,
    import: bool,
    reexport: bool,
    own: bool,
    /// How the item is used: `call`, `construct`, `pattern`, `write` or `borrow` (mutably) for a place, `through`
    /// for a module on the way to an item, `wildcard` for an enum matched by a catch-all arm, else `use`.
    kind: &'static str,
    from: Option<String>,
    interface: Option<String>,
}

struct Detail {
    column: usize,
    /// For an item of this crate: its name and the module that owns it.
    target: Option<(String, String)>,
    /// For a field, variant, or method of this crate, the key of the type or trait it is part of.
    whole: Option<String>,
}

impl Place {
    fn json(&self, detail: &Detail) -> String {
        let mut json = format!(
            "{{\"to\":{},\"module\":{},\"file\":{},\"line\":{},\"column\":{},\"member\":{},\"import\":{},\"reexport\":{},\"own\":{},\"kind\":{}",
            quote(&self.to),
            quote(&self.module),
            quote(&self.file),
            self.line,
            detail.column,
            self.member,
            self.import,
            self.reexport,
            self.own,
            quote(self.kind)
        );
        if let Some(from) = &self.from {
            write!(json, ",\"from\":{}", quote(from)).expect("write to string");
        }
        if let Some(interface) = &self.interface {
            write!(json, ",\"interface\":{}", quote(interface)).expect("write to string");
        }
        if let Some((name, module)) = &detail.target {
            write!(json, ",\"name\":{},\"to_module\":{}", quote(name), quote(module)).expect("write to string");
        }
        if let Some(whole) = &detail.whole {
            write!(json, ",\"whole\":{}", quote(whole)).expect("write to string");
        }
        json.push('}');
        json
    }
}

fn quote(text: &str) -> String {
    let mut quoted = String::with_capacity(text.len() + 2);
    quoted.push('"');
    for char in text.chars() {
        match char {
            '"' | '\\' => {
                quoted.push('\\');
                quoted.push(char);
            }
            char if char.is_control() => write!(quoted, "\\u{:04x}", u32::from(char)).expect("write to string"),
            char => quoted.push(char),
        }
    }
    quoted.push('"');
    quoted
}

struct Collector<'tcx> {
    tcx: TyCtxt<'tcx>,
    /// The workspace root; items and uses outside it are not recorded.
    root: PathBuf,
    cwd: PathBuf,
    test: bool,
    keys: HashMap<DefId, Option<String>>,
    /// The types of the crate by where their names are written, to find the type a derive is on.
    types: Vec<((String, usize, usize), DefId)>,
    typeck: Option<&'tcx TypeckResults<'tcx>>,
    /// How the expression about to be visited is changed as a place: `write` or `borrow`.
    place: Option<&'static str>,
    context: Context,
    defs: Vec<String>,
    uses: BTreeMap<Place, Detail>,
    imports: Vec<String>,
    reexports: Vec<String>,
    caller_values: Vec<String>,
}

impl<'tcx> Collector<'tcx> {
    /// File relative to the workspace root, 1-based line and 0-based character column of where `span` starts.
    fn position(&self, span: Span) -> Option<(String, usize, usize)> {
        let location = self.tcx.sess.source_map().lookup_char_pos(span.lo());
        let FileName::Real(name) = &location.file.name else { return None };
        let path = name.local_path()?;
        let path = if path.is_absolute() { path.to_path_buf() } else { self.cwd.join(path) };
        let path = path.strip_prefix(&self.root).ok()?;
        Some((path.to_str()?.to_owned(), location.line, location.col.0))
    }

    /// An item is identified by where its name is written, which is the same in every crate that sees it.
    fn key(&mut self, def_id: DefId) -> Option<String> {
        if let Some(key) = self.keys.get(&def_id) {
            return key.clone();
        }
        let key = self.tcx.def_ident_span(def_id).and_then(|span| self.position(span));
        let key = key.map(|(file, line, column)| format!("{file}:{line}:{column}"));
        self.keys.insert(def_id, key.clone());
        key
    }

    fn module(&self, module: DefId) -> String {
        let path = self.tcx.def_path(module);
        let names: Vec<String> = path.data.iter().map(|part| part.data.to_string()).collect();
        names.join("::")
    }

    fn visibility(&self, def_id: LocalDefId) -> &'static str {
        match self.tcx.visibility(def_id) {
            ty::Visibility::Public => "pub",
            ty::Visibility::Restricted(module) => {
                if module.to_def_id() == self.tcx.parent_module_from_def_id(def_id).to_def_id() {
                    "private"
                } else {
                    "crate"
                }
            }
        }
    }

    /// Records an item or field. Returns its key, and what its interface is the interface of: the key when the
    /// item is recorded, else its visibility, which then cannot be narrowed.
    fn define(
        &mut self,
        def_id: LocalDefId,
        kind: &str,
        span: Span,
        owner: Option<&str>,
    ) -> (Option<String>, Option<String>) {
        let visibility = self.visibility(def_id);
        let fixed = (visibility != "private").then(|| visibility.to_owned());
        let Some(ident) = self.tcx.def_ident_span(def_id) else { return (None, fixed) };
        let Some(key) = self.key(def_id.to_def_id()) else { return (None, fixed) };
        // a name written by a macro has no place to report
        if visibility == "private" || ident.from_expansion() {
            return (Some(key), fixed);
        }
        // tests are compiled again with the crate, which is where its items are recorded
        if self.test {
            return (Some(key.clone()), Some(key));
        }
        let Some((file, line, column)) = self.position(ident) else { return (Some(key), fixed) };
        // where the item starts, below its attributes, which the compiler keeps no place for; an item a macro
        // writes around the name starts in the macro, so only the line of the name is the caller's
        let start = if span.from_expansion() { None } else { self.position(span) };
        let item_line = start.filter(|(start, ..)| *start == file).map_or(line, |(_, line, _)| line);
        let module = self.module(self.tcx.parent_module_from_def_id(def_id).to_def_id());
        let mut json = format!(
            "{{\"key\":{},\"file\":{},\"line\":{line},\"column\":{column},\"item_line\":{item_line},\"kind\":{},\"name\":{},\"visibility\":{},\"module\":{}",
            quote(&key),
            quote(&file),
            quote(kind),
            quote(self.tcx.item_name(def_id.to_def_id()).as_str()),
            quote(visibility),
            quote(&module),
        );
        if let Some(owner) = owner {
            write!(json, ",\"owner\":{}", quote(owner)).expect("write to string");
        }
        json.push('}');
        self.defs.push(json);
        (Some(key.clone()), Some(key))
    }

    /// How a path is used, from the expression or pattern it is the whole of.
    fn path_kind(&self, id: HirId) -> &'static str {
        match self.tcx.hir_node(id) {
            hir::Node::Pat(_) | hir::Node::PatExpr(_) => "pattern",
            hir::Node::Expr(expr) => match expr.kind {
                hir::ExprKind::Struct(..) => "construct",
                hir::ExprKind::Path(_) => match self.tcx.parent_hir_node(id) {
                    hir::Node::Expr(hir::Expr { kind: hir::ExprKind::Call(callee, _), .. }) if callee.hir_id == id => {
                        "call"
                    }
                    _ => "use",
                },
                _ => "use",
            },
            _ => "use",
        }
    }

    /// Records a use of what `def_id` stands for: a constructor is a use of its type and of every field it takes,
    /// a variant also of its enum, and an item of a trait also of the trait.
    fn record(&mut self, def_id: DefId, span: Span, hir_id: HirId, member: bool, kind: &'static str) {
        let tcx = self.tcx;
        let (mut def_id, mut kind) = (def_id, kind);
        if let DefKind::Ctor(of, _) = tcx.def_kind(def_id) {
            def_id = tcx.parent(def_id);
            if kind != "pattern" {
                kind = "construct";
            }
            // importing the name is not calling it
            if of == CtorOf::Struct && !self.context.in_use {
                self.fields(def_id, span, hir_id, kind);
            }
        }
        if tcx.def_kind(def_id) == DefKind::Variant {
            self.add(def_id, span, hir_id, member, kind);
            def_id = tcx.parent(def_id);
        }
        if matches!(tcx.def_kind(def_id), DefKind::AssocFn | DefKind::AssocConst | DefKind::AssocTy) {
            // a trait must be visible wherever its items are used
            let parent = tcx.parent(def_id);
            if tcx.def_kind(parent) == DefKind::Trait {
                self.add(parent, span, hir_id, true, "use");
            }
        }
        self.add(def_id, span, hir_id, member, kind);
    }

    /// Every field of a struct, as its constructor names them.
    fn fields(&mut self, adt: DefId, span: Span, hir_id: HirId, kind: &'static str) {
        for field in &self.tcx.adt_def(adt).non_enum_variant().fields {
            self.add(field.did, span, hir_id, true, kind);
        }
    }

    /// The type or trait a field, variant, or item of a trait or impl is part of, if the same module owns it.
    fn whole(&self, def_id: DefId) -> Option<DefId> {
        let tcx = self.tcx;
        let parent = tcx.parent(def_id);
        let whole = match tcx.def_kind(def_id) {
            DefKind::Variant => parent,
            DefKind::Field if tcx.def_kind(parent) == DefKind::Variant => tcx.parent(parent),
            DefKind::Field => parent,
            DefKind::AssocFn | DefKind::AssocConst | DefKind::AssocTy if tcx.def_kind(parent) == DefKind::Trait => {
                parent
            }
            DefKind::AssocFn | DefKind::AssocConst | DefKind::AssocTy => {
                tcx.type_of(parent).instantiate_identity().skip_normalization().ty_adt_def()?.did()
            }
            _ => return None,
        };
        let module = |id: DefId| id.as_local().map(|id| tcx.parent_module_from_def_id(id));
        (module(whole)? == module(def_id)?).then_some(whole)
    }

    fn add(&mut self, def_id: DefId, span: Span, hir_id: HirId, member: bool, kind: &'static str) {
        let tcx = self.tcx;
        let def_kind = tcx.def_kind(def_id);
        match def_kind {
            DefKind::Fn
            | DefKind::AssocFn
            | DefKind::AssocConst
            | DefKind::AssocTy
            | DefKind::Struct
            | DefKind::Enum
            | DefKind::Union
            | DefKind::Variant
            | DefKind::Trait
            | DefKind::TyAlias
            | DefKind::Const { .. }
            | DefKind::Static { .. }
            | DefKind::Field
            | DefKind::Mod => {}
            _ => return,
        }
        let Some(to) = self.key(def_id) else { return };
        let Some((file, line, column)) = self.position(span.source_callsite()) else { return };
        let module = self.module(tcx.parent_module(hir_id).to_def_id());
        let target = def_id.as_local().map(|local| {
            let owner =
                if def_kind == DefKind::Mod { def_id } else { tcx.parent_module_from_def_id(local).to_def_id() };
            (tcx.item_name(def_id).to_string(), self.module(owner))
        });
        // a field is its type's own, and so is a variant a derive names without making one from other data
        let derived = self.context.derive.is_some_and(|copies| copies || kind != "construct");
        let owner = match def_kind {
            DefKind::Field => self.key(tcx.parent(def_id)),
            DefKind::Variant if derived => self.key(tcx.parent(def_id)),
            _ => None,
        };
        let place = Place {
            own: self.context.own.contains(&to) || owner.is_some_and(|owner| self.context.own.contains(&owner)),
            to,
            module,
            file,
            line,
            member,
            import: self.context.in_use,
            reexport: self.context.reexport,
            kind,
            from: self.context.from.clone(),
            interface: if self.context.in_body { None } else { self.context.interface.clone() },
        };
        let whole = if target.is_some() { self.whole(def_id).and_then(|whole| self.key(whole)) } else { None };
        self.uses.entry(place).or_insert(Detail { column, target, whole });
    }

    fn import(&mut self, tree: &hir::UseTree<'tcx>, from: DefId, mut parent: Option<DefId>) {
        let tcx = self.tcx;
        let mut prefix = tree.prefix.segments;
        if let hir::UseKind::Single(_) = tree.kind {
            prefix = prefix.split_last().expect("a named import has a name").1;
        }
        // rustc can leave `super` unresolved, including in the prefix of a grouped import.
        for segment in prefix {
            match segment.ident.as_str() {
                "super" => parent = tcx.opt_parent(parent.unwrap_or(from)),
                "self" => parent = Some(from),
                "crate" => parent = Some(CRATE_DEF_ID.to_def_id()),
                _ => {
                    if let Res::Def(_, id) = segment.res {
                        parent = Some(id);
                    }
                }
            }
        }
        if let hir::UseKind::Nested { items } = tree.kind {
            for (child, ..) in items {
                self.import(child, from, parent);
            }
            return;
        }
        let hir::UseKind::Single(_) = tree.kind else { return };
        let Some(last) = tree.prefix.segments.last() else { return };
        if last.ident.span.from_expansion() || matches!(last.ident.as_str(), "self" | "super" | "crate") {
            return;
        }
        let parent = parent.unwrap_or(CRATE_DEF_ID.to_def_id());
        let Some((file, line, column)) = self.position(last.ident.span) else { return };
        for res in tree.prefix.res.present_items() {
            let Res::Def(kind, id) = res else { continue };
            if !id.is_local() || matches!(kind, DefKind::Ctor(..) | DefKind::Macro(..)) || id.is_crate_root() {
                continue;
            }
            let Some(reexports) = self.reexports_outside(id, from) else { continue };
            let reexports: Vec<String> = reexports.iter().map(|path| quote(path)).collect();
            self.imports.push(format!(
                "{{\"file\":{},\"line\":{line},\"column\":{column},\"path\":{},\"named\":{},\"reexports\":[{}]}}",
                quote(&file),
                quote(&self.module(id)),
                quote(&self.child(parent, last.ident.name)),
                reexports.join(",")
            ));
        }
    }

    /// The paths by which the modules around a definition hand it on to `from`, which is not in them; the outermost
    /// is last. Nothing for an item inside a body.
    fn reexports_outside(&self, id: DefId, from: DefId) -> Option<Vec<String>> {
        let tcx = self.tcx;
        let mut paths = Vec::new();
        let mut module = tcx.parent(id);
        loop {
            if !matches!(tcx.def_kind(module), DefKind::Mod | DefKind::Enum) {
                return None;
            }
            // the crate root is around every import
            let Some(around) = tcx.opt_parent(module) else { return Some(paths) };
            if module != tcx.parent(id) && !tcx.is_descendant_of(from, module) {
                let children = tcx.module_children_local(module.expect_local()).iter();
                let handed = children.filter(|child| child.res.opt_def_id() == Some(id));
                let visible = handed.filter(|child| child.vis.is_accessible_from(from, tcx));
                paths.extend(visible.map(|child| self.child(module, child.ident.name)));
            }
            module = around;
        }
    }

    fn child(&self, module: DefId, name: Symbol) -> String {
        let module = self.module(module);
        if module.is_empty() { name.to_string() } else { format!("{module}::{name}") }
    }

    /// A `use` that is not private, with each thing it names: the module that owns it for one of this crate, else
    /// its crate, and whether that is of the workspace. Unlike uses, what is outside the workspace is recorded too.
    fn reexport(&mut self, item: &hir::Item<'tcx>, tree: &hir::UseTree<'tcx>) {
        let tcx = self.tcx;
        let def_id = item.owner_id.def_id;
        if let hir::UseKind::Nested { items } = tree.kind {
            for (tree, ..) in items {
                self.reexport(item, tree);
            }
            return;
        }
        let path = tree.prefix;
        let Some(segment) = path.segments.last() else { return };
        if self.test || self.visibility(def_id) == "private" || segment.ident.span.from_expansion() {
            return;
        }
        let Some((file, line, column)) = self.position(segment.ident.span) else { return };
        let start = self.position(item.span).filter(|(start, ..)| *start == file);
        let item_line = start.map_or(line, |(_, line, _)| line);
        let module = self.module(tcx.parent_module_from_def_id(def_id).to_def_id());
        for res in path.res.present_items() {
            let Res::Def(kind, to) = res else { continue };
            let mut json = format!(
                "{{\"file\":{},\"line\":{line},\"column\":{column},\"item_line\":{item_line},\"module\":{},\"name\":{}",
                quote(&file),
                quote(&module),
                quote(segment.ident.as_str()),
            );
            if let Some(local) = to.as_local() {
                let owner = if kind == DefKind::Mod { to } else { tcx.parent_module_from_def_id(local).to_def_id() };
                write!(json, ",\"to_module\":{}", quote(&self.module(owner))).expect("write to string");
            } else {
                let workspace = self.position(tcx.def_span(to)).is_some();
                let name = tcx.crate_name(to.krate);
                write!(json, ",\"to_crate\":{},\"workspace\":{workspace}", quote(name.as_str()))
                    .expect("write to string");
            }
            json.push('}');
            self.reexports.push(json);
        }
    }

    /// The catch-all arms of a match on an enum, which take every variant added later without the compiler asking.
    fn wildcards(&mut self, scrutinee: Ty<'tcx>, arms: &[hir::Arm<'tcx>]) {
        fn catch_all(pat: &hir::Pat<'_>) -> bool {
            match pat.kind {
                hir::PatKind::Wild | hir::PatKind::Binding(_, _, _, None) => true,
                hir::PatKind::Ref(inner, ..) => catch_all(inner),
                hir::PatKind::Or(pats) => pats.iter().any(catch_all),
                _ => false,
            }
        }
        let Some(adt) = scrutinee.peel_refs().ty_adt_def().filter(|adt| adt.is_enum()) else { return };
        for arm in arms {
            // a macro's arm is not the caller's to change
            if arm.guard.is_none() && catch_all(arm.pat) && !arm.pat.span.from_expansion() {
                self.add(adt.did(), arm.pat.span, arm.hir_id, false, "wildcard");
            }
        }
    }

    /// A `#[track_caller]` function named as a value instead of called: whoever calls the value is not in its type,
    /// so the caller it reports is not where it is named. Functions outside the workspace are recorded too.
    fn caller_value(&mut self, expr: &hir::Expr<'tcx>, qpath: &hir::QPath<'tcx>, typeck: &TypeckResults<'tcx>) {
        let tcx = self.tcx;
        // a macro's code is not the caller's to change
        if expr.span.from_expansion() || self.path_kind(expr.hir_id) == "call" {
            return;
        }
        let Res::Def(DefKind::Fn | DefKind::AssocFn, def_id) = typeck.qpath_res(qpath, expr.hir_id) else { return };
        let env = ty::TypingEnv::post_analysis_no_rigid_aliases(tcx, typeck.hir_owner.def_id);
        let args = typeck.node_args(expr.hir_id);
        let tracked = match ty::Instance::try_resolve(tcx, env, def_id, args) {
            Ok(Some(instance)) => {
                // std's `Into::into` only hands the caller on to `From::from`, which decides
                let into = tcx.trait_of_assoc(def_id).filter(|into| tcx.is_diagnostic_item(sym::Into, *into));
                let from =
                    tcx.get_diagnostic_item(sym::From).and_then(|from| tcx.associated_item_def_ids(from).first());
                if let (Some(_), Some(from)) = (into.filter(|_| !instance.def_id().is_local()), from) {
                    let args = tcx.mk_args(&[args.type_at(1).into(), args.type_at(0).into()]);
                    let from = ty::Instance::try_resolve(tcx, env, *from, args);
                    from.ok().flatten().is_some_and(|from| from.def.requires_caller_location(tcx))
                } else {
                    instance.def.requires_caller_location(tcx)
                }
            }
            // too generic to say which impl; the declaration is what is known
            _ => tcx.codegen_fn_attrs(def_id).flags.contains(CodegenFnAttrFlags::TRACK_CALLER),
        };
        if !tracked {
            return;
        }
        let Some((file, line, column)) = self.position(expr.span) else { return };
        let name = tcx.sess.source_map().span_to_snippet(expr.span).unwrap_or_default();
        let json =
            format!("{{\"file\":{},\"line\":{line},\"column\":{column},\"name\":{}}}", quote(&file), quote(&name));
        self.caller_values.push(json);
    }

    /// The type a derive is written on, the first one named after the derive in its file, and whether it is `Clone`.
    fn derived(&mut self, span: Span) -> Option<(String, bool)> {
        let expansion = span.ctxt().outer_expn_data();
        let ExpnKind::Macro(MacroKind::Derive, name) = expansion.kind else { return None };
        let derive = self.position(expansion.call_site)?;
        let index = self.types.partition_point(|(position, _)| *position < derive);
        let (position, def_id) = self.types.get(index)?;
        if position.0 == derive.0 { self.key(*def_id).map(|key| (key, name == sym::Clone)) } else { None }
    }

    /// Visits an item with a context of its own, keeping what encloses it.
    fn nested(&mut self, visit: impl FnOnce(&mut Self)) {
        let typeck = self.typeck.take();
        let context = self.context.clone();
        self.context.in_body = false;
        self.context.in_use = false;
        self.context.reexport = false;
        self.context.in_struct = None;
        visit(self);
        self.context = context;
        self.typeck = typeck;
    }
}

impl<'tcx> Visitor<'tcx> for Collector<'tcx> {
    type NestedFilter = nested_filter::All;

    fn maybe_tcx(&mut self) -> Self::MaybeTyCtxt {
        self.tcx
    }

    fn visit_nested_body(&mut self, id: hir::BodyId) {
        let typeck = self.typeck.replace(self.tcx.typeck_body(id));
        let in_body = mem::replace(&mut self.context.in_body, true);
        let place = self.place.take();
        intravisit::walk_body(self, self.tcx.hir_body(id));
        self.place = place;
        self.context.in_body = in_body;
        self.typeck = typeck;
    }

    fn visit_item(&mut self, item: &'tcx hir::Item<'tcx>) {
        let def_id = item.owner_id.def_id;
        let kind = self.tcx.def_kind(def_id);
        let label = match kind {
            DefKind::Fn => Some("function"),
            DefKind::Struct => Some("struct"),
            DefKind::Enum => Some("enum"),
            DefKind::Union => Some("union"),
            DefKind::Trait => Some("trait"),
            DefKind::TyAlias => Some("type alias"),
            DefKind::Const { .. } => Some("constant"),
            DefKind::Static { .. } => Some("static"),
            _ => None,
        };
        if let hir::ItemKind::Use(tree) = &item.kind {
            if !self.test && item.vis_span.is_empty() {
                self.import(tree, self.tcx.parent_module_from_def_id(def_id).to_def_id(), None);
            } else {
                self.reexport(item, tree);
            }
        }
        self.nested(|this| {
            this.context.in_use = matches!(item.kind, hir::ItemKind::Use(..));
            this.context.reexport = this.context.in_use && this.tcx.visibility(def_id).is_public();
            // what a derive writes for a type is the type using itself
            if let Some((key, copies)) = this.derived(item.span) {
                this.context.derive = Some(copies);
                this.context.own.push(key);
            }
            if let DefKind::Impl { of_trait } = kind {
                this.context.in_trait_impl = of_trait;
                this.context.interface = None;
                let self_type = this.tcx.type_of(def_id).instantiate_identity().skip_normalization().ty_adt_def();
                this.context.self_type = self_type.and_then(|adt| this.key(adt.did()));
                this.context.own.extend(this.context.self_type.clone());
            } else if let Some(label) = label {
                let (key, interface) = this.define(def_id, label, item.span, None);
                this.context.interface = interface;
                if kind == DefKind::Struct {
                    this.context.in_struct.clone_from(&key);
                }
                this.context.from.clone_from(&key);
                this.context.own.extend(key);
            } else if kind == DefKind::Mod {
                this.define(def_id, "module", item.span, None);
            } else {
                this.context.interface = None;
            }
            intravisit::walk_item(this, item);
        });
    }

    fn visit_variant(&mut self, variant: &'tcx hir::Variant<'tcx>) {
        let owner = self.key(self.tcx.parent(variant.def_id.to_def_id()));
        self.define(variant.def_id, "variant", variant.span, owner.as_deref());
        intravisit::walk_variant(self, variant);
    }

    fn visit_trait_item(&mut self, item: &'tcx hir::TraitItem<'tcx>) {
        let def_id = item.owner_id.def_id;
        let label = match self.tcx.def_kind(def_id) {
            DefKind::AssocFn => Some("trait method"),
            DefKind::AssocConst => Some("trait constant"),
            _ => None,
        };
        self.nested(|this| {
            // the signature is part of the trait's interface
            let key = match label {
                Some(label) => {
                    let owner = this.key(this.tcx.parent(def_id.to_def_id()));
                    this.define(def_id, label, item.span, owner.as_deref()).0
                }
                None => this.key(def_id.to_def_id()),
            };
            this.context.from.clone_from(&key);
            this.context.own.extend(key);
            intravisit::walk_trait_item(this, item);
        });
    }

    fn visit_impl_item(&mut self, item: &'tcx hir::ImplItem<'tcx>) {
        let def_id = item.owner_id.def_id;
        let kind = self.tcx.def_kind(def_id);
        self.nested(|this| {
            if this.context.in_trait_impl {
                // signatures repeat the trait's; an associated type is as visible as the trait and the self type
                let exposed = this.context.self_type.clone().unwrap_or_else(|| "pub".to_owned());
                this.context.interface = (kind == DefKind::AssocTy).then_some(exposed);
                this.context.from = this.key(def_id.to_def_id());
            } else {
                let label = match kind {
                    DefKind::AssocFn => "method",
                    DefKind::AssocConst => "associated constant",
                    _ => "associated type",
                };
                let (key, interface) = this.define(def_id, label, item.span, None);
                this.context.interface = interface;
                this.context.from.clone_from(&key);
                this.context.own.extend(key);
            }
            intravisit::walk_impl_item(this, item);
        });
    }

    fn visit_field_def(&mut self, field: &'tcx hir::FieldDef<'tcx>) {
        let interface = self.context.interface.clone();
        if let Some(owner) = self.context.in_struct.clone() {
            self.context.interface = self.define(field.def_id, "field", field.span, Some(&owner)).1;
        }
        intravisit::walk_field_def(self, field);
        self.context.interface = interface;
    }

    fn visit_path(&mut self, path: &hir::Path<'tcx>, id: HirId) {
        let kind = self.path_kind(id);
        let last = path.segments.len().saturating_sub(1);
        for (index, segment) in path.segments.iter().enumerate() {
            if let Res::Def(def_kind, def_id) = segment.res {
                // a module on the way to an item is not what is used, but must be visible from here
                let kind = match def_kind {
                    _ if index == last => kind,
                    DefKind::Mod => "through",
                    _ => "use",
                };
                self.record(def_id, segment.ident.span, id, false, kind);
            }
        }
        match path.res {
            Res::Def(def_kind, def_id) => {
                self.record(def_id, path.span, id, false, kind);
                // rustc reads an alias in an interface as the type it stands for
                if def_kind == DefKind::TyAlias && self.context.interface.is_some() && !self.context.in_body {
                    for part in self.tcx.type_of(def_id).instantiate_identity().skip_normalization().walk() {
                        let named = part.as_type().and_then(|ty| match ty.kind() {
                            ty::Adt(adt, _) => Some(adt.did()),
                            ty::Dynamic(predicates, ..) => predicates.principal_def_id(),
                            _ => None,
                        });
                        if let Some(named) = named {
                            self.add(named, path.span, id, false, "use");
                        }
                    }
                }
            }
            // `Self(..)` names every field, as the constructor does
            Res::SelfCtor(impl_id) => {
                if let Some(adt) = self.tcx.type_of(impl_id).instantiate_identity().skip_normalization().ty_adt_def()
                    && adt.is_struct()
                {
                    self.fields(adt.did(), path.span, id, if kind == "pattern" { kind } else { "construct" });
                }
            }
            _ => {}
        }
        intravisit::walk_path(self, path);
    }

    fn visit_qpath(&mut self, qpath: &'tcx hir::QPath<'tcx>, id: HirId, _: Span) {
        if let hir::QPath::TypeRelative(_, segment) = qpath
            && let Some(typeck) = self.typeck
            && let Res::Def(_, def_id) = typeck.qpath_res(qpath, id)
        {
            self.record(def_id, segment.ident.span, id, false, self.path_kind(id));
        }
        intravisit::walk_qpath(self, qpath, id);
    }

    fn visit_expr(&mut self, expr: &'tcx hir::Expr<'tcx>) {
        let inherited = self.place.take();
        let Some(typeck) = self.typeck else { return intravisit::walk_expr(self, expr) };
        // a pointer leads out of the place it is in: what changes behind it is not the place
        let pointer = |ty: Ty<'tcx>| ty.is_ref() || ty.is_raw_ptr();
        let borrowed = typeck.expr_adjustments(expr).iter().any(|adjustment| {
            matches!(
                adjustment.kind,
                Adjust::Borrow(
                    AutoBorrow::Ref(AutoBorrowMutability::Mut { .. }) | AutoBorrow::RawPtr(hir::Mutability::Mut)
                )
            )
        });
        let place = if borrowed && !pointer(typeck.expr_ty(expr)) { Some("borrow") } else { inherited };
        // changing a place changes what it is part of
        let through = |base: &hir::Expr<'tcx>| place.filter(|_| !pointer(typeck.expr_ty(base)));
        match expr.kind {
            hir::ExprKind::MethodCall(segment, ..) => {
                if let Some(def_id) = typeck.type_dependent_def_id(expr.hir_id) {
                    self.record(def_id, segment.ident.span, expr.hir_id, true, "call");
                }
            }
            hir::ExprKind::Path(qpath) => self.caller_value(expr, &qpath, typeck),
            hir::ExprKind::Field(base, ident) => {
                if let Some(adt) = typeck.expr_ty_adjusted(base).ty_adt_def()
                    && !adt.is_enum()
                    && let Some(index) = typeck.opt_field_index(expr.hir_id)
                {
                    let field = adt.non_enum_variant().fields[index].did;
                    self.record(field, ident.span, expr.hir_id, true, place.unwrap_or("use"));
                }
                self.place = through(base);
            }
            hir::ExprKind::Index(base, ..) if !typeck.is_method_call(expr) => self.place = through(base),
            hir::ExprKind::Unary(hir::UnOp::Deref, base) if !typeck.is_method_call(expr) => {
                self.place = through(base);
            }
            hir::ExprKind::AddrOf(_, hir::Mutability::Mut, _) => self.place = Some("borrow"),
            hir::ExprKind::Assign(target, value, _) | hir::ExprKind::AssignOp(_, target, value) => {
                self.visit_expr(value);
                self.place = Some("write");
                self.visit_expr(target);
                return;
            }
            hir::ExprKind::Match(scrutinee, arms, hir::MatchSource::Normal) => {
                self.wildcards(typeck.expr_ty(scrutinee), arms);
            }
            hir::ExprKind::Struct(qpath, fields, tail) => {
                if let Some(adt) = typeck.expr_ty(expr).ty_adt_def() {
                    let variant = adt.variant_of_res(typeck.qpath_res(qpath, expr.hir_id));
                    for field in fields {
                        if let Some(index) = typeck.opt_field_index(field.hir_id) {
                            let field_id = variant.fields[index].did;
                            self.record(field_id, field.ident.span, expr.hir_id, true, "construct");
                        }
                    }
                    // `..base` reads every field that is not written
                    if matches!(tail, hir::StructTailExpr::Base(_)) {
                        for field in &variant.fields {
                            self.record(field.did, expr.span, expr.hir_id, true, "use");
                        }
                    }
                }
            }
            _ => {}
        }
        intravisit::walk_expr(self, expr);
    }

    fn visit_pat(&mut self, pat: &'tcx hir::Pat<'tcx>) {
        if let Some(typeck) = self.typeck
            && let hir::PatKind::Struct(qpath, fields, _) = pat.kind
            && let Some(adt) = typeck.pat_ty(pat).ty_adt_def()
        {
            let variant = adt.variant_of_res(typeck.qpath_res(&qpath, pat.hir_id));
            for field in fields {
                if let Some(index) = typeck.opt_field_index(field.hir_id) {
                    self.record(variant.fields[index].did, field.ident.span, pat.hir_id, true, "pattern");
                }
            }
        }
        intravisit::walk_pat(self, pat);
    }
}
