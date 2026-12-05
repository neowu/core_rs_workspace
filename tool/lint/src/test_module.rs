use proc_macro2::Delimiter;
use proc_macro2::Group;
use proc_macro2::TokenStream;
use proc_macro2::TokenTree;
use syn::Attribute;
use syn::File;
use syn::Ident;
use syn::Item;

use super::diagnostic::Finding;
use super::diagnostic::Rule;

const TESTS_OUTSIDE_TEST_MODULE: Rule = Rule {
    name: "tests_outside_test_module",
    help: &[
        "a test function under `src` goes inside a `#[cfg(test)] mod tests` in the same file; a test module",
        "in a separate file is not recognized. There is no exception.",
    ],
};

const CFG_TEST_OUTSIDE_TEST_MODULE: Rule = Rule {
    name: "cfg_test_outside_test_module",
    help: &[
        "under `src`, `cfg(test)` is only written as `#[cfg(test)] mod tests { .. }`. Move a test-only helper into",
        "that module; if it is too much for a unit test, write an e2e test instead. Code outside the module is",
        "the same with and without tests. There is no exception.",
    ],
};

/// Test functions that are not inside a `#[cfg(test)]` module, and `cfg(test)` anywhere but on an inline `mod tests`.
/// Read as written, so what a macro writes is not seen.
pub(super) fn check(source: &str, file: &File) -> Vec<Finding> {
    let mut findings = Vec::new();
    visit(&file.items, &mut findings);
    if let Ok(tokens) = source.parse() {
        scan(tokens, &mut findings);
    }
    findings
}

/// Tokens rather than syntax, so every place an attribute or `cfg!` can be written is covered.
fn scan(stream: TokenStream, findings: &mut Vec<Finding>) {
    let tokens: Vec<TokenTree> = stream.into_iter().collect();
    let mut index = 0;
    while let Some(token) = tokens.get(index) {
        index += 1;
        let rest = tokens.get(index..).unwrap_or_default();
        let condition = match (token, rest) {
            (TokenTree::Punct(hash), [TokenTree::Group(attr), after @ ..]) if hash.as_char() == '#' => {
                index += 1;
                let condition = attribute_condition(attr);
                if condition.as_ref().is_some_and(|(name, condition)| name == "cfg" && is_test_alone(condition))
                    && let Some(body) = test_module_body(after)
                {
                    index += body + 1;
                    continue;
                }
                condition.map(|(_, condition)| condition)
            }
            (TokenTree::Punct(hash), [TokenTree::Punct(bang), TokenTree::Group(attr), ..])
                if hash.as_char() == '#' && bang.as_char() == '!' =>
            {
                index += 2;
                attribute_condition(attr).map(|(_, condition)| condition)
            }
            (TokenTree::Ident(name), [TokenTree::Punct(bang), TokenTree::Group(args), ..])
                if name == "cfg" && bang.as_char() == '!' =>
            {
                index += 2;
                Some(args.stream())
            }
            (TokenTree::Group(group), _) => {
                scan(group.stream(), findings);
                None
            }
            _ => None,
        };
        if condition.is_some_and(mentions_test) {
            let start = token.span().start();
            findings.push(Finding {
                rule: CFG_TEST_OUTSIDE_TEST_MODULE,
                message: "`cfg(test)` is only for `#[cfg(test)] mod tests { .. }`; move test-only code into it"
                    .to_owned(),
                line: start.line,
                column: start.column + 1,
            });
        }
    }
}

/// The name and condition of `[cfg(condition)]` and `[cfg_attr(condition, ..)]`.
fn attribute_condition(attr: &Group) -> Option<(String, TokenStream)> {
    let mut tokens = attr.stream().into_iter();
    let (Some(TokenTree::Ident(name)), Some(TokenTree::Group(args))) = (tokens.next(), tokens.next()) else {
        return None;
    };
    let name = name.to_string();
    let args = args.stream().into_iter();
    match name.as_str() {
        "cfg" => Some((name, args.collect())),
        "cfg_attr" => {
            let condition =
                args.take_while(|token| !matches!(token, TokenTree::Punct(punct) if punct.as_char() == ','));
            Some((name, condition.collect()))
        }
        _ => None,
    }
}

fn is_test_alone(condition: &TokenStream) -> bool {
    let mut tokens = condition.clone().into_iter();
    matches!((tokens.next(), tokens.next()), (Some(TokenTree::Ident(name)), None) if name == "test")
}

fn mentions_test(condition: TokenStream) -> bool {
    condition.into_iter().any(|token| match token {
        TokenTree::Ident(name) => name == "test",
        TokenTree::Group(group) => mentions_test(group.stream()),
        TokenTree::Punct(_) | TokenTree::Literal(_) => false,
    })
}

/// Where the body of `mod tests { .. }` is in the tokens after its `#[cfg(test)]`, past any other attribute.
fn test_module_body(tokens: &[TokenTree]) -> Option<usize> {
    let mut index = 0;
    while let [TokenTree::Punct(hash), TokenTree::Group(_), ..] = tokens.get(index..)?
        && hash.as_char() == '#'
    {
        index += 2;
    }
    match tokens.get(index..)? {
        [TokenTree::Ident(keyword), TokenTree::Ident(name), TokenTree::Group(body), ..]
            if keyword == "mod" && name == "tests" && body.delimiter() == Delimiter::Brace =>
        {
            Some(index + 2)
        }
        _ => None,
    }
}

fn visit(items: &[Item], findings: &mut Vec<Finding>) {
    for item in items {
        match item {
            Item::Fn(function) if function.attrs.iter().any(is_test) => {
                let name = &function.sig.ident;
                let start = name.span().start();
                findings.push(Finding {
                    rule: TESTS_OUTSIDE_TEST_MODULE,
                    message: format!("test `{name}` is outside a `#[cfg(test)]` module; move it into one"),
                    line: start.line,
                    column: start.column + 1,
                });
            }
            Item::Mod(module) if !cfg_test(&module.attrs) => {
                if let Some((_, items)) = &module.content {
                    visit(items, findings);
                }
            }
            _ => {}
        }
    }
}

/// `#[test]` and what stands for it, like `#[tokio::test]` and `#[integration_test]`.
fn is_test(attr: &Attribute) -> bool {
    attr.path().segments.last().is_some_and(|segment| segment.ident == "test" || segment.ident == "integration_test")
}

pub(super) fn cfg_test(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| attr.path().is_ident("cfg") && attr.parse_args::<Ident>().is_ok_and(|arg| arg == "test"))
}

#[cfg(test)]
mod tests {
    use super::check;

    /// `line:column name` of the tests reported.
    fn found(source: &str) -> Vec<String> {
        let file = syn::parse_file(source).unwrap();
        check(source, &file)
            .into_iter()
            .filter(|finding| finding.rule.name == "tests_outside_test_module")
            .map(|finding| {
                let name = finding.message.split('`').nth(1).unwrap().to_owned();
                format!("{}:{} {name}", finding.line, finding.column)
            })
            .collect()
    }

    #[test]
    fn accepts_tests_in_a_test_module() {
        let source = "fn real() {}\n#[cfg(test)]\nmod tests {\n    #[test]\n    fn works() {}\n    mod inner {\n        #[tokio::test]\n        async fn works() {}\n    }\n}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn reports_tests_outside() {
        let source = "#[test]\nfn top() {}\nmod plain {\n    #[tokio::test(flavor = \"multi_thread\")]\n    async fn nested() {}\n    #[integration_test]\n    async fn e2e() {}\n}\n";
        assert_eq!(found(source), ["2:4 top", "5:14 nested", "7:14 e2e"]);
    }

    #[test]
    fn reports_a_test_that_is_only_cfg_test_itself() {
        assert_eq!(found("#[cfg(test)]\n#[test]\nfn alone() {}\n"), ["3:4 alone"]);
    }

    /// `line:column` of the `cfg(test)` reported.
    fn cfg_found(source: &str) -> Vec<String> {
        let file = syn::parse_file(source).unwrap();
        check(source, &file)
            .into_iter()
            .filter(|finding| finding.rule.name == "cfg_test_outside_test_module")
            .map(|finding| format!("{}:{}", finding.line, finding.column))
            .collect()
    }

    #[test]
    fn accepts_cfg_test_on_an_inline_tests_module() {
        let source = "/// `#[cfg(test)]` in a comment\n#[cfg(feature = \"test\")]\nfn real() {}\nmod inner {\n    #[cfg(test)]\n    // why\n    #[allow(unused)]\n    mod tests {\n        #[cfg(test)]\n        fn helper() {}\n    }\n}\n";
        assert_eq!(cfg_found(source), Vec::<String>::new());
    }

    #[test]
    fn reports_cfg_test_on_anything_else() {
        let source = "#[cfg(test)]\nfn helper() {}\n#[cfg(test)]\nmod support {}\n#[cfg(test)]\nmod tests;\nstruct S {\n    #[cfg(test)]\n    field: u8,\n}\nimpl S {\n    #[cfg(test)]\n    fn reset(&mut self) {}\n}\n";
        assert_eq!(cfg_found(source), ["1:1", "3:1", "5:1", "8:5", "12:5"]);
    }

    #[test]
    fn reports_code_that_differs_under_test() {
        let source = "#![cfg(test)]\n#[cfg(not(test))]\nfn real() {}\n#[cfg(any(test, feature = \"x\"))]\nfn either() {}\n#[cfg_attr(test, derive(Debug))]\nstruct S;\n#[cfg_attr(unix, test)]\nfn f() -> bool {\n    cfg!(test)\n}\n";
        assert_eq!(cfg_found(source), ["1:1", "2:1", "4:1", "6:1", "10:5"]);
    }
}
