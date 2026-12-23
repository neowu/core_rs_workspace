use std::ops::RangeInclusive;

use proc_macro2::Span;
use syn::File;
use syn::Item;
use syn::spanned::Spanned as _;

use super::diagnostic::Finding;
use super::diagnostic::Rule;
use super::test_module::cfg_test;

const FILE_TOO_LONG: Rule = Rule {
    name: "file_too_long",
    help: &[
        "split the file by responsibility, into modules named after what they own, not `utils` or `part2`, and keep",
        "closely related types together. A large type can stay in the parent with its private state, while children",
        "implement parts of it in separate `impl` blocks. The top-level `#[cfg(test)] mod tests` is not counted, so",
        "unit tests stay inline. There is no exception.",
    ],
};

pub(super) fn check(source: &str, file: &File, max_lines: usize) -> Option<Finding> {
    let (line, count) = overflow(source, file, max_lines)?;
    Some(Finding {
        rule: FILE_TOO_LONG,
        message: format!(
            "file has {count} lines excluding `#[cfg(test)] mod tests`, more than the limit of {max_lines}"
        ),
        line,
        column: 1,
    })
}

/// The first line past the limit and the total line count, both ignoring the top-level `#[cfg(test)] mod tests`.
fn overflow(source: &str, file: &File, max_lines: usize) -> Option<(usize, usize)> {
    // leaving test items out only lowers the count
    if source.lines().count() <= max_lines {
        return None;
    }
    let test_lines: Vec<RangeInclusive<usize>> =
        file.items.iter().filter(|item| is_test(item)).map(|item| lines(item.span())).collect();
    let code_lines: Vec<usize> =
        (1..=source.lines().count()).filter(|line| !test_lines.iter().any(|range| range.contains(line))).collect();
    code_lines.get(max_lines).map(|line| (*line, code_lines.len()))
}

fn lines(span: Span) -> RangeInclusive<usize> {
    span.start().line..=span.end().line
}

/// `cfg_test_outside_test_module` leaves `mod tests` as the only item `cfg(test)` is on.
fn is_test(item: &Item) -> bool {
    matches!(item, Item::Mod(module) if cfg_test(&module.attrs))
}

#[cfg(test)]
mod tests {
    const MAX_LINES: usize = 20;

    fn overflow(source: &str, max_lines: usize) -> Option<(usize, usize)> {
        super::overflow(source, &syn::parse_file(source).unwrap(), max_lines)
    }

    fn code(lines: usize) -> String {
        "const C: u8 = 0;\n".repeat(lines)
    }

    #[test]
    fn accepts_files_at_the_limit() {
        assert_eq!(overflow(&code(MAX_LINES), MAX_LINES), None);
    }

    #[test]
    fn reports_first_line_past_the_limit() {
        assert_eq!(overflow(&code(MAX_LINES + 2), MAX_LINES), Some((MAX_LINES + 1, MAX_LINES + 2)));
    }

    #[test]
    fn excludes_cfg_test_items() {
        let tests = "#[cfg(test)]\nmod tests {\n    #[test]\n    fn it_works() {}\n}\n";
        assert_eq!(overflow(&format!("{tests}{}", code(MAX_LINES)), MAX_LINES), None);
        assert_eq!(
            overflow(&format!("{tests}{}", code(MAX_LINES + 1)), MAX_LINES),
            Some((MAX_LINES + 6, MAX_LINES + 1)),
            "line numbers are in the original file"
        );
    }

    #[test]
    fn counts_other_cfg_items() {
        let source = format!("#[cfg(not(test))]\nfn real() {{}}\n{}", code(MAX_LINES - 1));
        assert_eq!(overflow(&source, MAX_LINES), Some((MAX_LINES + 1, MAX_LINES + 1)));
    }
}
