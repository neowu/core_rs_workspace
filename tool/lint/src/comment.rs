use super::diagnostic::Finding;
use super::diagnostic::Rule;

const COMMENT_TOO_LONG: Rule = Rule {
    name: "comment_too_long",
    help: &[
        "a comment says why, or records a decision, in a line or two. What the code does is read from the code;",
        "design, usage and detail go to the spec. Shorten the comment or move it there. `// lint:` marker",
        "lines are not counted. There is no exception.",
    ],
};

/// Comment blocks, the adjacent lines that hold nothing but a comment, over `max_lines`, and their lines over
/// `max_width`, without which the line count says little.
pub(super) fn check(source: &str, comment: &[bool], max_lines: usize, max_width: usize) -> Vec<Finding> {
    let lines: Vec<&str> = source.lines().collect();
    let is_comment = |index: usize| comment.get(index).copied().unwrap_or_default();
    let mut findings = Vec::new();
    let mut start = 0;
    while start < lines.len() {
        let end = (start..=lines.len()).find(|index| !is_comment(*index)).unwrap_or(lines.len());
        let block = lines.get(start..end).unwrap_or_default();
        let count = block.iter().filter(|line| !line.trim_start().starts_with("// lint: ")).count();
        if count > max_lines {
            findings.push(finding(
                start,
                block,
                format!(
                    "comment is {count} lines, more than the limit of {max_lines}; keep why, the rest goes to the spec"
                ),
            ));
        }
        for (offset, line) in block.iter().enumerate() {
            let width = line.chars().count();
            if width > max_width {
                findings.push(finding(
                    start + offset,
                    block.get(offset..).unwrap_or_default(),
                    format!("comment line is {width} columns wide, more than the limit of {max_width}; shorten it"),
                ));
            }
        }
        start = end + 1;
    }
    findings
}

fn finding(index: usize, lines: &[&str], message: String) -> Finding {
    let indent = lines.first().map_or(0, |line| line.chars().take_while(|char| char.is_whitespace()).count());
    Finding { rule: COMMENT_TOO_LONG, message, line: index + 1, column: indent + 1 }
}

#[cfg(test)]
mod tests {
    use super::check;
    use crate::lexer::lex;

    /// `line:column` and the first number of the message.
    fn found(source: &str) -> Vec<String> {
        check(source, &lex(source).comment, 2, 40)
            .into_iter()
            .map(|finding| {
                let number: String = finding.message.chars().skip_while(|char| !char.is_ascii_digit()).collect();
                format!("{}:{} {}", finding.line, finding.column, number.split(' ').next().unwrap())
            })
            .collect()
    }

    #[test]
    fn accepts_comments_at_the_limit() {
        let source = "//! one\n//! two\n\n/// one\n/// two\n// lint: expect(unused_pub), a reason\nfn f() {\n    // one\n    // two\n    g(); // after code\n    // one\n}\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn reports_blocks_over_the_limit() {
        let source = "/// one\n///\n/// three\nfn f() {\n    // one\n    // two\n    /* three\n    four */\n}\n";
        assert_eq!(found(source), ["1:1 3", "5:5 4"]);
    }

    #[test]
    fn reports_wide_lines() {
        let source = format!("// one\nfn f() {{\n    // {}\n}}\n", "wide ".repeat(8));
        assert_eq!(found(&source), ["3:5 47"]);
    }

    #[test]
    fn skips_what_only_looks_like_a_comment() {
        let source = "const A: &str = \"\n// one\n// two\n// three \\\" \n\";\nconst B: &str = r#\"\n// one\n\"// two\n// three\n\"#;\nfn f<'a>(x: &'a str) -> (char, char, u8) {\n    ('\"', '\\'', b'/')\n}\n// one\n// two\n// three\n";
        assert_eq!(found(source), ["14:1 3"]);
    }
}
