use syn::Fields;
use syn::File;
use syn::Ident;
use syn::Item;
use syn::ItemStruct;
use syn::Type;
use syn::ext::IdentExt as _;

use super::diagnostic::Finding;
use super::diagnostic::Rule;

const FIELD_NAME_PREFIX: Rule = Rule {
    name: "field_name_prefix",
    help: &[
        "a field name does not start with what its struct already says: the struct's name (`Order.order_id` is",
        "`Order.id`), or a prefix all its fields share, which goes into the struct's name or marks a struct of",
        "its own. A shared suffix is fine: it is the kind or unit, as in `connect_timeout`, `read_timeout`.",
        "Rename the fields; `#[serde(rename = \"..\")]` keeps an outside name. A field whose rest would be a",
        "keyword (`Event.event_type`) is left alone. There is no exception.",
    ],
};

/// A shared prefix is only reported from this many fields, as fewer share one by chance.
const MIN_FIELDS: usize = 3;

/// Structs as written, in inline modules too; what a macro writes is not seen.
pub(super) fn check(file: &File) -> Vec<Finding> {
    let mut findings = Vec::new();
    visit(&file.items, &mut findings);
    findings
}

fn visit(items: &[Item], findings: &mut Vec<Finding>) {
    for item in items {
        match item {
            Item::Struct(item) => check_struct(item, findings),
            Item::Mod(module) => {
                if let Some((_, items)) = &module.content {
                    visit(items, findings);
                }
            }
            _ => {}
        }
    }
}

fn check_struct(item: &ItemStruct, findings: &mut Vec<Finding>) {
    let Fields::Named(fields) = &item.fields else { return };
    let fields: Vec<_> = fields.named.iter().filter_map(|field| Some((field.ident.as_ref()?, &field.ty))).collect();
    let names: Vec<String> = fields.iter().map(|(ident, _)| ident.unraw().to_string()).collect();

    let own = format!("{}_", snake_case(&item.ident.to_string()));
    let mut repeats = false;
    for ((ident, _), name) in fields.iter().zip(&names) {
        // the prefix stays where the rest is no name of its own, as `type` in `event_type`
        if let Some(rest) = name.strip_prefix(&own).filter(|rest| syn::parse_str::<Ident>(rest).is_ok()) {
            repeats = true;
            let start = ident.span().start();
            findings.push(Finding {
                rule: FIELD_NAME_PREFIX,
                message: format!("field `{name}` starts with the name of struct `{}`; name it `{rest}`", item.ident),
                line: start.line,
                column: start.column + 1,
            });
        }
    }

    // flags read as `is_x`, `has_x` on purpose
    let all_bool = fields.iter().all(|(_, ty)| matches!(ty, Type::Path(path) if path.path.is_ident("bool")));
    if repeats || fields.len() < MIN_FIELDS || all_bool {
        return;
    }
    let prefix = common_prefix(&names);
    if !prefix.is_empty() {
        let start = item.ident.span().start();
        findings.push(Finding {
            rule: FIELD_NAME_PREFIX,
            message: format!(
                "all fields of struct `{}` start with `{prefix}_`; drop it, or move it into the struct's name",
                item.ident
            ),
            line: start.line,
            column: start.column + 1,
        });
    }
}

/// The leading words every name shares, leaving each at least one word of its own.
fn common_prefix(names: &[String]) -> String {
    let mut names = names.iter().map(|name| name.split('_').collect::<Vec<_>>());
    let Some(mut prefix) = names.next() else { return String::new() };
    prefix.pop();
    for name in names {
        let shared = prefix.iter().zip(&name).take_while(|(left, right)| left == right).count();
        prefix.truncate(shared.min(name.len().saturating_sub(1)));
    }
    prefix.join("_").trim_matches('_').to_owned()
}

/// `HttpConfig` and `HTTPConfig` are both `http_config`.
fn snake_case(name: &str) -> String {
    let chars: Vec<char> = name.chars().collect();
    let mut snake = String::new();
    for (index, char) in chars.iter().enumerate() {
        let after_upper =
            index.checked_sub(1).and_then(|index| chars.get(index)).is_some_and(|char| char.is_uppercase());
        let before_lower = chars.get(index + 1).is_some_and(|char| char.is_lowercase());
        if char.is_uppercase() && index > 0 && (!after_upper || before_lower) {
            snake.push('_');
        }
        snake.extend(char.to_lowercase());
    }
    snake
}

#[cfg(test)]
mod tests {
    use super::check;
    use super::snake_case;

    /// `line:column` and the name the message suggests or the prefix it reports.
    fn found(source: &str) -> Vec<String> {
        let file = syn::parse_file(source).unwrap();
        check(&file)
            .into_iter()
            .map(|finding| {
                let subject = finding.message.split('`').rev().nth(1).unwrap().to_owned();
                format!("{}:{} {subject}", finding.line, finding.column)
            })
            .collect()
    }

    #[test]
    fn converts_struct_names() {
        assert_eq!(snake_case("Order"), "order");
        assert_eq!(snake_case("HttpConfig"), "http_config");
        assert_eq!(snake_case("HTTPConfig"), "http_config");
        assert_eq!(snake_case("OrderV2"), "order_v2");
    }

    #[test]
    fn reports_fields_that_start_with_the_struct_name() {
        let source = "struct Order {\n    order_id: u8,\n    pub r#order_total: u8,\n}\nmod inner {\n    struct HttpConfig {\n        http_config_port: u16,\n    }\n}\n";
        assert_eq!(found(source), ["2:5 id", "3:9 total", "7:9 port"]);
    }

    #[test]
    fn accepts_names_that_only_look_like_the_struct_name() {
        let source = "struct Order {\n    order: u8,\n    orders: u8,\n    ordered_at: u8,\n    last_order_id: u8,\n    id_order: u8,\n    order_type: u8,\n    order_2: u8,\n}\nstruct Pair(u8, u8);\nstruct Unit;\n";
        assert_eq!(found(source), Vec::<String>::new());
    }

    #[test]
    fn reports_a_prefix_all_fields_share() {
        let source = "struct Config {\n    http_host: u8,\n    http_port: u8,\n    http_path: u8,\n}\nstruct Deep {\n    max_pool_size: u8,\n    max_pool_idle: u8,\n    max_pool: u8,\n}\n";
        assert_eq!(found(source), ["1:8 http_", "6:8 max_"]);
    }

    #[test]
    fn accepts_shared_suffixes_and_partly_shared_prefixes() {
        let suffix = "struct Timeouts {\n    connect_timeout: u8,\n    read_timeout: u8,\n    write_timeout: u8,\n}\n";
        let two = "struct Two {\n    http_host: u8,\n    http_port: u8,\n}\n";
        let partly = "struct Partly {\n    http_host: u8,\n    http_port: u8,\n    name: u8,\n    httpd: u8,\n}\n";
        let flags = "struct Flags {\n    is_open: bool,\n    is_ready: bool,\n    is_done: bool,\n}\n";
        let hidden = "struct Hidden {\n    _a: u8,\n    _b: u8,\n    _c: u8,\n}\n";
        assert_eq!(found(&format!("{suffix}{two}{partly}{flags}")), Vec::<String>::new());
        assert_eq!(found(hidden), Vec::<String>::new());
    }
}
