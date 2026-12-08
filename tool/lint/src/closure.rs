use proc_macro2::Span;
use syn::Expr;
use syn::ExprAsync;
use syn::ExprClosure;
use syn::File;
use syn::ItemMod;
use syn::spanned::Spanned as _;
use syn::visit;
use syn::visit::Visit;

use super::diagnostic::Finding;
use super::diagnostic::Rule;
use super::test_module::cfg_test;

const CLOSURE_TOO_LONG: Rule = Rule {
    name: "closure_too_long",
    help: &[
        "a closure or `async` block this long is a function without a name or signature, and what it captures",
        "is written nowhere. Move it into a `fn` or `async fn` that takes what it needs. Blank and comment",
        "lines are not counted. There is no exception.",
    ],
};

/// Closures and `async` blocks of more than `max_lines` lines of code. Read as written, so code inside a macro
/// invocation is not seen. `#[cfg(test)]` modules are not checked.
pub(super) fn check(source: &str, file: &File, comment: &[bool], max_lines: usize) -> Vec<Finding> {
    let code = (1..)
        .zip(source.lines())
        .zip(comment)
        .filter(|((_, line), comment)| !**comment && !line.trim().is_empty())
        .map(|((number, _), _)| number)
        .collect();
    let mut closures = Closures { code, max_lines, findings: Vec::new() };
    closures.visit_file(file);
    closures.findings
}

struct Closures {
    /// The lines that hold code, from 1.
    code: Vec<usize>,
    max_lines: usize,
    findings: Vec<Finding>,
}

impl Closures {
    fn body(&mut self, kind: &str, span: Span) {
        let (start, end) = (span.start(), span.end());
        let count = self.code.iter().filter(|line| (start.line..=end.line).contains(line)).count();
        if count > self.max_lines {
            self.findings.push(Finding {
                rule: CLOSURE_TOO_LONG,
                message: format!(
                    "{kind} is {count} lines, more than the limit of {}; move it into a function",
                    self.max_lines
                ),
                line: start.line,
                column: start.column + 1,
            });
        }
    }
}

impl<'ast> Visit<'ast> for Closures {
    fn visit_item_mod(&mut self, node: &'ast ItemMod) {
        if !cfg_test(&node.attrs) {
            visit::visit_item_mod(self, node);
        }
    }

    fn visit_expr_closure(&mut self, node: &'ast ExprClosure) {
        self.body("closure", node.span());
        // `|| async { .. }` is one body, reported as the closure
        match &*node.body {
            Expr::Async(body) => self.visit_block(&body.block),
            body => self.visit_expr(body),
        }
    }

    fn visit_expr_async(&mut self, node: &'ast ExprAsync) {
        self.body("`async` block", node.span());
        visit::visit_expr_async(self, node);
    }
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::lexer::lex;

    /// `line:column` and what is reported with a limit of 3.
    fn found(source: &str) -> Vec<String> {
        let file = syn::parse_file(source).unwrap();
        check(source, &file, &lex(source).comment, 3)
            .into_iter()
            .map(|finding| {
                let what = finding.message.split(',').next().unwrap().to_owned();
                format!("{}:{} {what}", finding.line, finding.column)
            })
            .collect()
    }

    #[test]
    fn accepts_the_limit() {
        let source = "fn f() {\n    let g = || {\n        a();\n    };\n}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn reports_closures_and_async_blocks() {
        let source = "fn f() {\n    let g = |x| {\n        a();\n        b();\n    };\n    spawn(async move {\n        a();\n        b();\n    });\n}\n";
        assert_eq!(found(source), ["2:13 closure is 4 lines", "6:11 `async` block is 4 lines"]);
    }

    #[test]
    fn blank_and_comment_lines_are_not_counted() {
        let source = "fn f() {\n    let g = || {\n        // why\n\n        a();\n    };\n}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn closure_returning_an_async_block_is_one() {
        let source = "fn f() {\n    let g = || async move {\n        a();\n        b();\n    };\n}\n";
        assert_eq!(found(source), ["2:13 closure is 4 lines"]);
    }

    #[test]
    fn reports_a_long_closure_inside_another() {
        let source = "fn f() {\n    let g = || {\n        let h = || {\n            a();\n            b();\n        };\n    };\n}\n";
        assert_eq!(found(source), ["2:13 closure is 6 lines", "3:17 closure is 4 lines"]);
    }

    #[test]
    fn skips_test_modules() {
        let source = "#[cfg(test)]\nmod tests {\n    fn f() {\n        let g = || {\n            a();\n            b();\n        };\n    }\n}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }
}
