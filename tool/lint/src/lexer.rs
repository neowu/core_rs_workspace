/// Finds comments and string literals as rustc does: `//` in a string is no comment, and neither is a token.
struct Lexer {
    chars: Vec<char>,
    index: usize,
    line: usize,
    /// The index the line starts at.
    line_start: usize,
    /// Something other than whitespace came before on this line.
    code: bool,
    lexed: Lexed,
}

/// What the rules that read text, not syntax, need of a source file.
pub(super) struct Lexed {
    /// By line, from 0: whether it holds nothing but a comment.
    pub(super) comment: Vec<bool>,
    /// The first `\n` of each string literal that spans lines: line and column, from 1.
    pub(super) newline_escapes: Vec<(usize, usize)>,
}

pub(super) fn lex(source: &str) -> Lexed {
    Lexer::lex(source)
}

impl Lexer {
    fn lex(source: &str) -> Lexed {
        let lexed = Lexed { comment: vec![false; source.lines().count()], newline_escapes: Vec::new() };
        let mut lexer = Self { chars: source.chars().collect(), index: 0, line: 0, line_start: 0, code: false, lexed };
        while let Some(char) = lexer.peek(0) {
            match (char, lexer.peek(1)) {
                ('/', Some('/')) => {
                    lexer.mark();
                    lexer.skip_until(|lexer| lexer.peek(0) == Some('\n'));
                }
                ('/', Some('*')) => lexer.block_comment(),
                ('"', _) => {
                    lexer.index += 1;
                    lexer.string(None);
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
        lexer.lexed
    }

    fn peek(&self, offset: usize) -> Option<char> {
        self.chars.get(self.index + offset).copied()
    }

    fn next(&mut self) {
        if self.peek(0) == Some('\n') {
            self.line += 1;
            self.code = false;
            self.line_start = self.index + 1;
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
            && let Some(comment) = self.lexed.comment.get_mut(self.line)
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

    /// To the end of a string literal; a raw one closes with `"` and this many `#`, and has no escapes.
    fn string(&mut self, raw: Option<usize>) {
        let start = self.line;
        let hashes = raw.unwrap_or_default();
        let mut newline_escape = None;
        while let Some(char) = self.peek(0) {
            self.next();
            match char {
                '\\' if raw.is_none() => {
                    if self.peek(0) == Some('n') {
                        newline_escape.get_or_insert((self.line + 1, self.index - self.line_start));
                    }
                    self.next();
                }
                '"' if (0..hashes).all(|offset| self.chars.get(self.index + offset) == Some(&'#')) => {
                    self.index += hashes;
                    break;
                }
                _ => {}
            }
        }
        if self.line > start {
            self.lexed.newline_escapes.extend(newline_escape);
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
            self.string(Some(hashes));
        }
    }
}
