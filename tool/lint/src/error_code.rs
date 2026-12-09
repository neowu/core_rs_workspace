use proc_macro2::LineColumn;
use proc_macro2::TokenStream;
use proc_macro2::TokenTree;
use syn::File;
use syn::Item;
use syn::spanned::Spanned;

use super::diagnostic::Finding;
use super::diagnostic::Rule;
use super::test_module::cfg_test;

const ERROR_CODE_OUTSIDE_MODULE: Rule = Rule {
    name: "error_code_outside_module",
    help: &[
        "every error code a crate raises is declared once, as a `const` in a module named `error_code` (an",
        "`error_code.rs`, or `mod error_code { .. }` in `lib.rs`/`main.rs`), so they read as one list. Move the",
        "`ErrorCode::new(..)` there as `pub(crate) const NAME: ErrorCode = ErrorCode::new(\"NAME\");` and use",
        "the const. A code received from another service is deserialized, not built. There is no exception.",
    ],
};

type Range = (LineColumn, LineColumn);

/// `ErrorCode::new` anywhere but a `const` of an `error_code` module. Tokens are read, so macro arguments such as
/// `exception!(code = ErrorCode::new(".."), "..")` are seen. `#[cfg(test)]` modules are not checked.
pub(super) fn check(source: &str, file: &File, error_code_file: bool) -> Vec<Finding> {
    let Ok(tokens) = source.parse::<TokenStream>() else { return Vec::new() };
    let mut calls = Vec::new();
    find_calls(tokens, &mut calls);
    if calls.is_empty() {
        return Vec::new();
    }

    let mut allowed = Vec::new();
    allowed_ranges(&file.items, error_code_file, &mut allowed);
    calls
        .into_iter()
        .filter(|call| !allowed.iter().any(|(start, end)| start <= call && call < end))
        .map(|call| Finding {
            rule: ERROR_CODE_OUTSIDE_MODULE,
            message: "`ErrorCode::new` is not in a `const` of an `error_code` module; declare the code there"
                .to_owned(),
            line: call.line,
            column: call.column + 1,
        })
        .collect()
}

fn find_calls(tokens: TokenStream, calls: &mut Vec<LineColumn>) {
    let tokens: Vec<TokenTree> = tokens.into_iter().collect();
    for (index, token) in tokens.iter().enumerate() {
        match token {
            TokenTree::Group(group) => find_calls(group.stream(), calls),
            TokenTree::Ident(ident) if ident == "ErrorCode" => {
                let is_path = |offset: usize| matches!(tokens.get(index + offset), Some(TokenTree::Punct(punct)) if punct.as_char() == ':');
                let is_new = matches!(tokens.get(index + 3), Some(TokenTree::Ident(ident)) if ident == "new");
                if is_path(1) && is_path(2) && is_new {
                    calls.push(ident.span().start());
                }
            }
            _ => {}
        }
    }
}

fn allowed_ranges(items: &[Item], in_error_code: bool, allowed: &mut Vec<Range>) {
    for item in items {
        match item {
            Item::Const(item) if in_error_code => allowed.push(range(item)),
            Item::Mod(module) if cfg_test(&module.attrs) => allowed.push(range(module)),
            Item::Mod(module) => {
                if let Some((_, items)) = &module.content {
                    allowed_ranges(items, module.ident == "error_code", allowed);
                }
            }
            _ => {}
        }
    }
}

fn range(item: &impl Spanned) -> Range {
    let span = item.span();
    (span.start(), span.end())
}

#[cfg(test)]
mod tests {
    use super::check;

    /// `line:column` of each reported call.
    fn found(source: &str, error_code_file: bool) -> Vec<String> {
        let file = syn::parse_file(source).unwrap();
        check(source, &file, error_code_file)
            .into_iter()
            .map(|finding| format!("{}:{}", finding.line, finding.column))
            .collect()
    }

    #[test]
    fn accepts_consts_of_an_error_code_module() {
        let inline = "mod error_code {\n    pub const A: ErrorCode = ErrorCode::new(\"A\");\n}\n";
        assert_eq!(found(inline, false), Vec::<String>::new());
        assert_eq!(found("pub const A: ErrorCode = ErrorCode::new(\"A\");\n", true), Vec::<String>::new());
    }

    #[test]
    fn reports_calls_elsewhere() {
        let source = "const A: ErrorCode = ErrorCode::new(\"A\");\nmod other {\n    const B: ErrorCode = exception::ErrorCode::new(\"B\");\n}\nfn f() {\n    warn!(error_code = ErrorCode::new(\"C\"), \"message\");\n}\n";
        assert_eq!(found(source, false), ["1:22", "3:37", "6:24"]);
    }

    #[test]
    fn reports_calls_outside_a_const_in_an_error_code_module() {
        let source = "fn code() -> ErrorCode {\n    ErrorCode::new(\"A\")\n}\n";
        assert_eq!(found(source, true), ["2:5"]);
    }

    #[test]
    fn accepts_test_modules_and_other_functions() {
        let source = "fn f() {\n    ErrorCode::intern(\"A\");\n    Other::new(\"A\");\n}\n#[cfg(test)]\nmod tests {\n    fn t() {\n        ErrorCode::new(\"A\");\n    }\n}\n";
        assert_eq!(found(source, false), Vec::<String>::new());
    }
}
