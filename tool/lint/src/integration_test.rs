use syn::File;
use syn::Item;

use super::diagnostic::Finding;
use super::diagnostic::Rule;

const INTEGRATION_TEST_OUTSIDE_E2E: Rule = Rule {
    name: "integration_test_outside_e2e",
    help: &[
        "only an e2e test crate, a member under a directory `LintConfig::e2e_tests` names, has `#[integration_test]`",
        "tests, which start the system and may need services. Move the test to one; a test that only needs its own",
        "crate is a plain `#[test]`, in `#[cfg(test)] mod tests` or the crate's `tests/`. There is no exception.",
    ],
};

/// `#[integration_test]` functions of a member that is not an e2e test crate, read as written.
pub(super) fn check(file: &File) -> Vec<Finding> {
    let mut findings = Vec::new();
    visit(&file.items, &mut findings);
    findings
}

fn visit(items: &[Item], findings: &mut Vec<Finding>) {
    for item in items {
        match item {
            Item::Fn(function) => {
                let integration_test = function
                    .attrs
                    .iter()
                    .any(|attr| attr.path().segments.last().is_some_and(|segment| segment.ident == "integration_test"));
                if integration_test {
                    let name = &function.sig.ident;
                    let start = name.span().start();
                    findings.push(Finding {
                        rule: INTEGRATION_TEST_OUTSIDE_E2E,
                        message: format!("`#[integration_test]` `{name}` is not in an e2e test crate; move it to one"),
                        line: start.line,
                        column: start.column + 1,
                    });
                }
            }
            Item::Mod(module) => {
                if let Some((_, items)) = &module.content {
                    visit(items, findings);
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::check;

    fn found(source: &str) -> Vec<String> {
        let file = syn::parse_file(source).unwrap();
        check(&file)
            .into_iter()
            .map(|finding| format!("{}:{} {}", finding.line, finding.column, finding.message))
            .collect()
    }

    #[test]
    fn accepts_plain_tests() {
        let source = "#[test]\nfn unit() {}\n#[tokio::test]\nasync fn runtime() {}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn reports_integration_tests() {
        let source = "#[integration_test]\nasync fn top() {}\n#[cfg(test)]\nmod tests {\n    #[framework::integration_test]\n    async fn nested() {}\n}\n";
        assert_eq!(
            found(source),
            [
                "2:10 `#[integration_test]` `top` is not in an e2e test crate; move it to one",
                "6:14 `#[integration_test]` `nested` is not in an e2e test crate; move it to one",
            ]
        );
    }
}
