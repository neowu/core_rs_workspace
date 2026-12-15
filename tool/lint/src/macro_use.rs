use syn::Attribute;
use syn::File;
use syn::Item;
use syn::spanned::Spanned as _;

use super::diagnostic::Finding;
use super::diagnostic::Rule;

const MACRO_USE: Rule = Rule {
    name: "macro_use",
    help: &[
        "a macro is imported by path where it is used, as any other item: `use crate::exception;`. `#[macro_use]` on",
        "a `mod` or an `extern crate` puts macros in scope by position, so what a module sees depends on the order",
        "of the `mod` declarations, and a call does not show where its macro comes from. There is no exception.",
    ],
};

pub(super) fn check(file: &File) -> Vec<Finding> {
    let mut findings = Vec::new();
    visit(&file.items, &mut findings);
    findings
}

fn visit(items: &[Item], findings: &mut Vec<Finding>) {
    for item in items {
        let (attributes, kind) = match item {
            Item::Mod(module) => {
                if let Some((_, items)) = &module.content {
                    visit(items, findings);
                }
                (&module.attrs, "mod")
            }
            Item::ExternCrate(import) => (&import.attrs, "extern crate"),
            _ => continue,
        };
        for attribute in attributes.iter().filter(|attribute| is_macro_use(attribute)) {
            let start = attribute.span().start();
            findings.push(Finding {
                rule: MACRO_USE,
                message: format!("`#[macro_use]` on `{kind}`; import each macro by path with `use`"),
                line: start.line,
                column: start.column + 1,
            });
        }
    }
}

fn is_macro_use(attribute: &Attribute) -> bool {
    attribute.path().is_ident("macro_use")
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
    fn accepts_macros_imported_by_path() {
        let source = "extern crate self as this;\nuse crate::log::warn;\n\npub mod log;\n\nmacro_rules! m {\n    () => {};\n}\npub(crate) use m;\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn reports_macro_use() {
        let source = "#[macro_use]\nextern crate other;\n\n#[macro_use]\npub mod log;\n#[macro_use(m)]\nmod a;\n";
        assert_eq!(
            found(source),
            ["1:1 `#[macro_use]` on `extern crate`", "4:1 `#[macro_use]` on `mod`", "6:1 `#[macro_use]` on `mod`"]
        );
    }

    #[test]
    fn reports_inside_inline_modules() {
        let source = "mod outer {\n    #[macro_use]\n    mod inner {}\n}\n";
        assert_eq!(found(source), ["2:5 `#[macro_use]` on `mod`"]);
    }
}
