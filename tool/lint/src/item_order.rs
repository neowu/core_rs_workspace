use proc_macro2::Span;
use syn::File;
use syn::Ident;
use syn::Item;
use syn::UseTree;
use syn::Visibility;
use syn::spanned::Spanned as _;

use super::diagnostic::Finding;
use super::diagnostic::Rule;
use super::test_module::cfg_test;

const ITEM_ORDER: Rule = Rule {
    name: "item_order",
    help: &[
        "a module is written in this order: private `use`, `mod x;` declarations, `pub use` (any `use` that is not",
        "private), code, and `#[cfg(test)] mod tests` last. Without `mod x;` declarations all `use` are one block,",
        "which is how rustfmt groups them. An inline `mod x { .. }` is code. A `macro_rules!` definition and a",
        "`use` of its name go where the macro has to be in scope. There is no exception.",
    ],
};

/// The parts of a module, in the order they are written.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    Import,
    Module,
    Reexport,
    Code,
    Tests,
}

impl Part {
    const fn name(self) -> &'static str {
        match self {
            Self::Import => "`use`",
            Self::Module => "`mod` declaration",
            Self::Reexport => "`pub use`",
            Self::Code => "code",
            Self::Tests => "`#[cfg(test)] mod tests`",
        }
    }
}

/// Reported once per module, at the first item that comes after a later part.
pub(super) fn check(file: &File) -> Vec<Finding> {
    let mut findings = Vec::new();
    visit(&file.items, &mut findings);
    findings
}

fn visit(items: &[Item], findings: &mut Vec<Finding>) {
    let macros: Vec<&Ident> = items.iter().filter_map(macro_definition).collect();
    let has_modules = items.iter().any(|item| matches!(item, Item::Mod(module) if module.content.is_none()));
    let mut last = Part::Import;
    let mut reported = false;
    for item in items {
        if let Item::Mod(module) = item
            && let Some((_, items)) = &module.content
        {
            visit(items, findings);
        }
        let Some((part, span)) = part(item, &macros, has_modules) else { continue };
        if part < last && !reported {
            reported = true;
            let start = span.start();
            findings.push(Finding {
                rule: ITEM_ORDER,
                message: format!(
                    "{} comes after {}; the order is `use`, `mod x;`, `pub use`, code, `mod tests`",
                    part.name(),
                    last.name()
                ),
                line: start.line,
                column: start.column + 1,
            });
        }
        last = last.max(part);
    }
}

const fn macro_definition(item: &Item) -> Option<&Ident> {
    if let Item::Macro(definition) = item { definition.ident.as_ref() } else { None }
}

/// `None` for what has no place: `macro_rules!` is scoped by position, so it and a `use` of its name go where needed.
fn part(item: &Item, macros: &[&Ident], has_modules: bool) -> Option<(Part, Span)> {
    match item {
        Item::Macro(definition) if definition.ident.is_some() => None,
        Item::Use(import) if names_macro(&import.tree, macros) => None,
        Item::ExternCrate(import) => Some((Part::Import, import.extern_token.span)),
        Item::Use(import) if matches!(import.vis, Visibility::Inherited) => Some((Part::Import, import.use_token.span)),
        // rustfmt groups consecutive `use` whatever their visibility, so only `mod x;` keeps re-exports apart
        Item::Use(import) => Some((if has_modules { Part::Reexport } else { Part::Import }, import.vis.span())),
        Item::Mod(module) if module.content.is_none() => Some((Part::Module, module.mod_token.span)),
        Item::Mod(module) if cfg_test(&module.attrs) => Some((Part::Tests, module.mod_token.span)),
        _ => Some((Part::Code, item.span())),
    }
}

fn names_macro(tree: &UseTree, macros: &[&Ident]) -> bool {
    match tree {
        UseTree::Name(name) => macros.contains(&&name.ident),
        UseTree::Rename(rename) => macros.contains(&&rename.ident),
        UseTree::Path(_) | UseTree::Glob(_) | UseTree::Group(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::check;

    /// `line:column message` up to the `;`.
    fn found(source: &str) -> Vec<String> {
        check(&syn::parse_file(source).unwrap())
            .into_iter()
            .map(|finding| {
                let message = finding.message.split(';').next().unwrap().to_owned();
                format!("{}:{} {message}", finding.line, finding.column)
            })
            .collect()
    }

    #[test]
    fn accepts_the_order() {
        let source = "//! doc\n#![allow(unused)]\nextern crate self as this;\nuse std::fmt;\n\n#[cfg(unix)]\nmod a;\npub mod b;\n\npub use a::A;\npub(crate) use b::B;\n\nconst C: u8 = 0;\nmod inline {}\nfn f() {\n    use std::io;\n}\n\n#[cfg(test)]\nmod tests {\n    use super::f;\n    fn helper() {}\n}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn accepts_one_use_block_without_mod_declarations() {
        let source = "use std::fmt;\npub use std::io;\nuse crate::x::Y;\nfn f() {}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn reports_the_first_item_out_of_order() {
        assert_eq!(found("mod a;\nuse std::fmt;\nuse std::io;\n"), ["2:1 `use` comes after `mod` declaration"]);
        assert_eq!(found("use std::fmt;\npub use a::A;\nmod a;\n"), ["3:1 `mod` declaration comes after `pub use`"]);
        assert_eq!(found("mod a;\nfn f() {}\npub(crate) use a::A;\n"), ["3:1 `pub use` comes after code"]);
        assert_eq!(found("fn f() {}\nuse std::fmt;\n"), ["2:1 `use` comes after code"]);
        assert_eq!(found("mod inline {}\nmod a;\n"), ["2:1 `mod` declaration comes after code"]);
    }

    #[test]
    fn reports_code_after_the_test_module() {
        let source = "#[cfg(test)]\nmod tests {}\n\nfn f() {}\n";
        assert_eq!(found(source), ["4:1 code comes after `#[cfg(test)] mod tests`"]);
    }

    #[test]
    fn reports_inside_inline_modules() {
        let source = "mod inline {\n    fn f() {}\n    use std::fmt;\n}\n#[cfg(test)]\nmod tests {\n    fn helper() {}\n    use super::f;\n}\n";
        assert_eq!(found(source), ["3:5 `use` comes after code", "8:5 `use` comes after code"]);
    }

    #[test]
    fn leaves_macro_definitions_and_their_use_anywhere() {
        let source = "use std::fmt;\n\nmacro_rules! m {\n    () => {};\n}\npub(crate) use m;\nmacro_rules! n {\n    () => {};\n}\nuse n as other;\n\nmod a;\n\npub use a::A;\n\nfn f() {}\nmacro_rules! late {\n    () => {};\n}\npub(crate) use late;\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn counts_other_item_macros_as_code() {
        assert_eq!(found("thread_local! {}\nuse std::fmt;\n"), ["2:1 `use` comes after code"]);
    }
}
