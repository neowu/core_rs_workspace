use proc_macro2::Span;
use syn::Expr;
use syn::ExprForLoop;
use syn::ExprIf;
use syn::ExprLoop;
use syn::ExprMatch;
use syn::ExprWhile;
use syn::File;
use syn::ImplItemFn;
use syn::ItemFn;
use syn::ItemImpl;
use syn::ItemMod;
use syn::TraitItemFn;
use syn::visit;
use syn::visit::Visit;

use super::diagnostic::Finding;
use super::diagnostic::Rule;
use super::test_module::cfg_test;

const DEEP_NESTING: Rule = Rule {
    name: "deep_nesting",
    help: &[
        "`if`, `match`, `for`, `while` and `loop` count one level each inside a function; an `else if` chain is",
        "one level, and closures and plain blocks are none. Flatten with an early `return`/`continue`,",
        "`let .. else`, `?`, a combined condition or a tuple `match`, or move the inner part into a function of",
        "its own. There is no exception.",
    ],
};

/// Control flow nested deeper than `max` levels in a function. Read as written, so code inside a macro invocation is
/// not seen. `#[cfg(test)]` items are not checked.
pub(super) fn check(file: &File, max: usize) -> Vec<Finding> {
    let mut nesting = Nesting { max, depth: 0, findings: Vec::new() };
    nesting.visit_file(file);
    nesting.findings
}

struct Nesting {
    max: usize,
    depth: usize,
    findings: Vec<Finding>,
}

impl Nesting {
    /// Reported once, where the limit is first passed: what is deeper is inside what was reported.
    fn level(&mut self, keyword: &str, span: Span, visit: impl FnOnce(&mut Self)) {
        self.depth += 1;
        if self.depth == self.max + 1 {
            let start = span.start();
            self.findings.push(Finding {
                rule: DEEP_NESTING,
                message: format!(
                    "`{keyword}` is nested {} levels deep, more than the limit of {}; flatten it or move it into a function",
                    self.depth, self.max
                ),
                line: start.line,
                column: start.column + 1,
            });
        }
        visit(self);
        self.depth -= 1;
    }

    fn function(&mut self, visit: impl FnOnce(&mut Self)) {
        let depth = self.depth;
        self.depth = 0;
        visit(self);
        self.depth = depth;
    }
}

impl<'ast> Visit<'ast> for Nesting {
    fn visit_item_mod(&mut self, node: &'ast ItemMod) {
        if !cfg_test(&node.attrs) {
            visit::visit_item_mod(self, node);
        }
    }

    fn visit_item_impl(&mut self, node: &'ast ItemImpl) {
        if !cfg_test(&node.attrs) {
            visit::visit_item_impl(self, node);
        }
    }

    fn visit_item_fn(&mut self, node: &'ast ItemFn) {
        if !cfg_test(&node.attrs) {
            self.function(|this| visit::visit_item_fn(this, node));
        }
    }

    fn visit_impl_item_fn(&mut self, node: &'ast ImplItemFn) {
        if !cfg_test(&node.attrs) {
            self.function(|this| visit::visit_impl_item_fn(this, node));
        }
    }

    fn visit_trait_item_fn(&mut self, node: &'ast TraitItemFn) {
        self.function(|this| visit::visit_trait_item_fn(this, node));
    }

    fn visit_expr_if(&mut self, node: &'ast ExprIf) {
        self.visit_expr(&node.cond);
        // the whole `else if` chain is one level
        self.level("if", node.if_token.span, |this| {
            let mut link = node;
            loop {
                this.visit_block(&link.then_branch);
                match link.else_branch.as_ref().map(|(_, branch)| &**branch) {
                    Some(Expr::If(next)) => {
                        this.depth -= 1;
                        this.visit_expr(&next.cond);
                        this.depth += 1;
                        link = next;
                    }
                    Some(branch) => break this.visit_expr(branch),
                    None => break,
                }
            }
        });
    }

    fn visit_expr_match(&mut self, node: &'ast ExprMatch) {
        self.visit_expr(&node.expr);
        self.level("match", node.match_token.span, |this| {
            for arm in &node.arms {
                this.visit_arm(arm);
            }
        });
    }

    fn visit_expr_for_loop(&mut self, node: &'ast ExprForLoop) {
        self.visit_expr(&node.expr);
        self.level("for", node.for_token.span, |this| this.visit_block(&node.body));
    }

    fn visit_expr_while(&mut self, node: &'ast ExprWhile) {
        self.visit_expr(&node.cond);
        self.level("while", node.while_token.span, |this| this.visit_block(&node.body));
    }

    fn visit_expr_loop(&mut self, node: &'ast ExprLoop) {
        self.level("loop", node.loop_token.span, |this| this.visit_block(&node.body));
    }
}

#[cfg(test)]
mod tests {
    use super::check;

    /// `line:column keyword` of what is reported with a limit of 2.
    fn found(source: &str) -> Vec<String> {
        let file = syn::parse_file(source).unwrap();
        check(&file, 2)
            .into_iter()
            .map(|finding| {
                let keyword = finding.message.split('`').nth(1).unwrap().to_owned();
                format!("{}:{} {keyword}", finding.line, finding.column)
            })
            .collect()
    }

    #[test]
    fn accepts_the_limit() {
        let source = "fn f(a: Option<u8>) {\n    for _ in 0..1 {\n        if let Some(_) = a {\n            g();\n        }\n    }\n}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn reports_where_the_limit_is_passed_once() {
        let source = "fn f(a: u8) {\n    loop {\n        match a {\n            1 => while a > 0 {\n                if a > 1 {}\n            },\n            _ => {}\n        }\n    }\n}\n";
        assert_eq!(found(source), ["4:18 while"]);
    }

    #[test]
    fn else_if_chain_is_one_level() {
        let source = "fn f(a: u8) {\n    if a == 0 {\n    } else if a == 1 {\n        if a > 0 {}\n    } else if a == 2 {\n    } else {\n        if a > 0 {\n            if a > 1 {}\n        }\n    }\n}\n";
        assert_eq!(found(source), ["8:13 if"]);
    }

    #[test]
    fn closures_and_blocks_are_no_level() {
        let source = "fn f(a: u8) {\n    if a > 0 {\n        let g = || {\n            unsafe {\n                if a > 1 {}\n            }\n        };\n    }\n}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn each_function_starts_over() {
        let source = "impl S {\n    fn f(&self) {\n        if a {\n            if b {\n                fn inner() {\n                    if c {\n                        if d {}\n                    }\n                }\n                if e {}\n            }\n        }\n    }\n}\n";
        assert_eq!(found(source), ["10:17 if"]);
    }

    #[test]
    fn skips_test_modules() {
        let source = "#[cfg(test)]\nmod tests {\n    fn f() {\n        if a {\n            if b {\n                if c {}\n            }\n        }\n    }\n}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }
}
