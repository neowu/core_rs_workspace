use super::diagnostic::Finding;
use super::diagnostic::Rule;

const COMMENT_TOO_LONG: Rule = Rule {
    name: "comment_too_long",
    help: "a comment says why, or records a decision, in a line or two. What the code does is read from the code;\n  \
           design, usage and detail go to the spec. Shorten the comment or move it there. `// lint:` marker\n  \
           lines are not counted. There is no exception.",
};

/// Comment blocks, the adjacent lines that hold nothing but a comment, over `max_lines`, and their lines over
/// `max_width`, without which the line count says little.
pub(super) fn check(source: &str, max_lines: usize, max_width: usize) -> Vec<Finding> {
    let lines: Vec<&str> = source.lines().collect();
    let comment = Lexer::comment_lines(source, lines.len());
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

/// Finds comments as rustc does, since `//` in a string literal is not one, and a doc comment is not a token.
struct Lexer {
    chars: Vec<char>,
    index: usize,
    line: usize,
    /// Something other than whitespace came before on this line.
    code: bool,
    comment: Vec<bool>,
}

impl Lexer {
    /// By line, from 0: whether it holds nothing but a comment.
    fn comment_lines(source: &str, lines: usize) -> Vec<bool> {
        let mut lexer =
            Self { chars: source.chars().collect(), index: 0, line: 0, code: false, comment: vec![false; lines] };
        while let Some(char) = lexer.peek(0) {
            match (char, lexer.peek(1)) {
                ('/', Some('/')) => {
                    lexer.mark();
                    lexer.skip_until(|lexer| lexer.peek(0) == Some('\n'));
                }
                ('/', Some('*')) => lexer.block_comment(),
                ('"', _) => {
                    lexer.index += 1;
                    lexer.string(0);
                }
                ('\'', Some('\\')) => {
                    lexer.index += 3;
                    lexer.skip_until(|lexer| lexer.peek(0) == Some('\''));
                    lexer.index += 1;
                }
                ('\'', _) => lexer.index += if lexer.peek(2) == Some('\'') { 3 } else { 1 },
                _ if char.is_alphabetic() || char == '_' => lexer.identifier(),
                _ => lexer.next(),
            }
            lexer.code |= !char.is_whitespace();
        }
        lexer.comment
    }

    fn peek(&self, offset: usize) -> Option<char> {
        self.chars.get(self.index + offset).copied()
    }

    fn next(&mut self) {
        if self.peek(0) == Some('\n') {
            self.line += 1;
            self.code = false;
        }
        self.index += 1;
    }

    fn skip_until(&mut self, end: impl Fn(&Self) -> bool) {
        while self.peek(0).is_some() && !end(self) {
            self.next();
        }
    }

    fn mark(&mut self) {
        if !self.code
            && let Some(comment) = self.comment.get_mut(self.line)
        {
            *comment = true;
        }
    }

    /// Nested, as Rust allows.
    fn block_comment(&mut self) {
        let mut depth = 0;
        loop {
            self.mark();
            match (self.peek(0), self.peek(1)) {
                (Some('/'), Some('*')) => {
                    depth += 1;
                    self.index += 2;
                }
                (Some('*'), Some('/')) => {
                    depth -= 1;
                    self.index += 2;
                    if depth == 0 {
                        return;
                    }
                }
                (Some(_), _) => self.next(),
                (None, _) => return,
            }
        }
    }

    /// To the end of a string literal that closes with `"` and this many `#`; an escape is skipped when there is none.
    fn string(&mut self, hashes: usize) {
        while let Some(char) = self.peek(0) {
            self.next();
            match char {
                '\\' if hashes == 0 => self.next(),
                '"' if (0..hashes).all(|offset| self.chars.get(self.index + offset) == Some(&'#')) => {
                    self.index += hashes;
                    return;
                }
                _ => {}
            }
        }
    }

    /// An identifier, or the raw string literal it turns out to prefix, like `r#"..."#`.
    fn identifier(&mut self) {
        let start = self.index;
        self.skip_until(|lexer| !lexer.peek(0).is_some_and(|char| char.is_alphanumeric() || char == '_'));
        let name: String = self.chars.get(start..self.index).unwrap_or_default().iter().collect();
        let hashes = self.chars.get(self.index..).unwrap_or_default().iter().take_while(|char| **char == '#').count();
        if ["r", "br", "cr"].contains(&name.as_str()) && self.chars.get(self.index + hashes) == Some(&'"') {
            self.index += hashes + 1;
            self.string(hashes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::check;

    /// `line:column` and the first number of the message.
    fn found(source: &str) -> Vec<String> {
        check(source, 2, 40)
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
