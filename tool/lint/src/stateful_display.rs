use proc_macro2::Span;
use syn::Expr;
use syn::ExprMethodCall;
use syn::File;
use syn::ImplItem;
use syn::ItemImpl;
use syn::ItemMod;
use syn::Macro;
use syn::Token;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned as _;
use syn::visit;
use syn::visit::Visit;

use super::diagnostic::Finding;
use super::diagnostic::Rule;
use super::test_module::cfg_test;

const STATEFUL_DISPLAY: Rule = Rule {
    name: "stateful_display",
    help: &[
        "`fmt` of a `Display` or `Debug` impl only reads `self` and writes to the formatter. One value may be",
        "formatted twice (an `error!` message goes to the trace and to `error_message`), or cut short at a length",
        "limit, so state it changes ends up wrong, and a line it logs is dropped while the outer line is written.",
        "Change the state or log before formatting, and keep in the value what `fmt` prints. There is no exception.",
    ],
};

/// Writes into the current action.
const LOG_MACROS: [&str; 6] = ["log", "warn", "error", "context", "stats", "span"];

/// What changes state behind `&self` or logs, in `fmt` of a `Display` or `Debug` impl. Matched by method name and
/// argument count, also in macro arguments that read as expressions. `#[cfg(test)]` modules are not checked.
pub(super) fn check(file: &File) -> Vec<Finding> {
    let mut impls = Impls { findings: Vec::new() };
    impls.visit_file(file);
    impls.findings
}

struct Impls {
    findings: Vec<Finding>,
}

impl<'ast> Visit<'ast> for Impls {
    fn visit_item_mod(&mut self, node: &'ast ItemMod) {
        if !cfg_test(&node.attrs) {
            visit::visit_item_mod(self, node);
        }
    }

    fn visit_item_impl(&mut self, node: &'ast ItemImpl) {
        let name = node.trait_.as_ref().and_then(|(path, _)| path.segments.last()).map(|segment| &segment.ident);
        let Some(name) = name.filter(|name| *name == "Display" || *name == "Debug") else {
            visit::visit_item_impl(self, node);
            return;
        };
        let mut body = Body { name: name.to_string(), findings: &mut self.findings };
        for item in &node.items {
            if let ImplItem::Fn(method) = item
                && method.sig.ident == "fmt"
            {
                body.visit_block(&method.block);
            }
        }
    }
}

struct Body<'a> {
    /// `Display` or `Debug`.
    name: String,
    findings: &'a mut Vec<Finding>,
}

impl Body<'_> {
    fn report(&mut self, what: &str, does: &str, span: Span) {
        let start = span.start();
        self.findings.push(Finding {
            rule: STATEFUL_DISPLAY,
            message: format!("{what} in `fmt` of a `{}` impl {does}; do it before formatting", self.name),
            line: start.line,
            column: start.column + 1,
        });
    }
}

impl<'ast> Visit<'ast> for Body<'_> {
    fn visit_expr_method_call(&mut self, node: &'ast ExprMethodCall) {
        let method = node.method.to_string();
        if changes_state(&method, node.args.len()) {
            self.report(&format!("`.{method}()`"), "changes state", node.method.span());
        }
        visit::visit_expr_method_call(self, node);
    }

    fn visit_macro(&mut self, node: &'ast Macro) {
        if let Some(name) = node.path.segments.last().map(|segment| segment.ident.to_string())
            && LOG_MACROS.contains(&name.as_str())
        {
            self.report(&format!("`{name}!`"), "writes to the current action", node.path.span());
        }
        // `write!(f, "{}", self.count.replace(1))`, a macro that does not read as expressions is not seen
        if let Ok(arguments) = node.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
            for argument in &arguments {
                self.visit_expr(argument);
            }
        }
    }
}

/// `Cell`, `RefCell`, `Mutex` and atomics, told from `Iterator::take(n)` and `str::replace(a, b)` by the arguments.
fn changes_state(method: &str, arguments: usize) -> bool {
    match (method, arguments) {
        ("borrow_mut" | "take" | "lock", 0) | ("set" | "replace", 1) | ("store" | "swap", 2) => true,
        _ => method.starts_with("fetch_") || method.starts_with("compare_exchange"),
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

    fn display(body: &str) -> String {
        format!(
            "impl fmt::Display for A {{\n    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {{\n{body}\n    }}\n}}\n"
        )
    }

    #[test]
    fn accepts_fmt_that_only_reads() {
        let body = r#"let name = self.name.replace('_', " ");
for item in self.items.iter().take(3) { write!(f, "{item}")?; }
write!(f, "{name} {}", self.count.get())"#;
        assert_eq!(found(&display(body)), Vec::<String>::new());
    }

    #[test]
    fn reports_state_changes() {
        let body =
            "self.count.set(1);\nself.total.fetch_add(1, Ordering::Relaxed);\nlet _ = self.cache.borrow_mut();\nOk(())";
        assert_eq!(
            found(&display(body)),
            [
                "3:12 `.set()` in `fmt` of a `Display` impl changes state",
                "4:12 `.fetch_add()` in `fmt` of a `Display` impl changes state",
                "5:20 `.borrow_mut()` in `fmt` of a `Display` impl changes state",
            ]
        );
    }

    #[test]
    fn reports_inside_macro_arguments() {
        let body = r#"write!(f, "{}", self.count.replace(1))"#;
        assert_eq!(found(&display(body)), ["3:28 `.replace()` in `fmt` of a `Display` impl changes state"]);
    }

    #[test]
    fn reports_log_macros() {
        let source = "impl Debug for A {\n    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {\n        log!(\"a\");\n        framework::warn!(error_code = CODE, \"b\");\n        f.write_str(\"a\")\n    }\n}\n";
        assert_eq!(
            found(source),
            [
                "3:9 `log!` in `fmt` of a `Debug` impl writes to the current action",
                "4:9 `warn!` in `fmt` of a `Debug` impl writes to the current action",
            ]
        );
    }

    #[test]
    fn skips_other_impls_and_test_modules() {
        let source = "impl A {\n    fn fmt(&self) {\n        self.count.set(1);\n    }\n}\n\n#[cfg(test)]\nmod tests {\n    impl fmt::Display for A {\n        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {\n            self.count.set(1);\n            Ok(())\n        }\n    }\n}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }
}
