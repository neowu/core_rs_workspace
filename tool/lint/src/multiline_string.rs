use super::diagnostic::Finding;
use super::diagnostic::Rule;
use super::lexer::Lexed;

const NEWLINE_ESCAPE_IN_MULTILINE_STRING: Rule = Rule {
    name: "newline_escape_in_multiline_string",
    help: &[
        "a string literal that spans lines writes no `\\n`: the lines of the source and of the text should be the",
        "same ones. Write one single-line string per line of text (a slice of lines, a `writeln!` each), or real",
        "line breaks in the literal. A single-line string may use `\\n`. There is no exception.",
    ],
};

pub(super) fn check(lexed: &Lexed) -> Vec<Finding> {
    let finding = |&(line, column)| Finding {
        rule: NEWLINE_ESCAPE_IN_MULTILINE_STRING,
        message: "string literal spans lines and also writes `\\n`; use one or the other".to_owned(),
        line,
        column,
    };
    lexed.newline_escapes.iter().map(finding).collect()
}

#[cfg(test)]
mod tests {
    use crate::lexer::lex;

    fn found(source: &str) -> Vec<(usize, usize)> {
        lex(source).newline_escapes
    }

    #[test]
    fn accepts_strings_that_use_one() {
        let single = r#"const A: &str = "one\ntwo\n";"#;
        let multiple = "const B: &str = \"one\ntwo \\\\n\";\nconst C: &str = r\"one\\n\ntwo\";\n";
        assert_eq!(found(&format!("{single}\n{multiple}")), []);
    }

    #[test]
    fn reports_strings_that_use_both() {
        let continued = r#"const A: &str = "one\n\"#;
        let source = format!("{continued}\n    two\\n\";\nconst B: &[u8] = b\"\none\\n\";\n");
        assert_eq!(found(&source), [(1, 21), (4, 4)]);
    }
}
