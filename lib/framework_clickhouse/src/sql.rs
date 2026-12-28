use std::fmt::Debug;

use framework::exception;
use framework::exception::Exception;
use framework::time::Date;
use framework::time::DateTime;
use framework::write_str;

use crate::row::RowType;

/// A param is written into the sql as a literal; `Debug` is what the action log shows.
pub trait QueryParam: Debug + Sync {
    fn write_sql(&self, sql: &mut String);
}

impl QueryParam for str {
    fn write_sql(&self, sql: &mut String) {
        sql.push('\'');
        for char in self.chars() {
            if matches!(char, '\'' | '\\') {
                sql.push('\\');
            }
            sql.push(char);
        }
        sql.push('\'');
    }
}

impl QueryParam for String {
    fn write_sql(&self, sql: &mut String) {
        self.as_str().write_sql(sql);
    }
}

impl QueryParam for Date {
    fn write_sql(&self, sql: &mut String) {
        self.to_rfc3339().write_sql(sql);
    }
}

impl QueryParam for DateTime {
    fn write_sql(&self, sql: &mut String) {
        self.to_rfc3339().write_sql(sql);
    }
}

macro_rules! display_param {
    ($($type:ty)*) => {
        $(impl QueryParam for $type {
            fn write_sql(&self, sql: &mut String) {
                write_str!(sql, "{self}");
            }
        })*
    };
}

display_param! { bool i32 i64 }

impl<T: QueryParam> QueryParam for Option<T> {
    fn write_sql(&self, sql: &mut String) {
        match self {
            Some(value) => value.write_sql(sql),
            None => sql.push_str("NULL"),
        }
    }
}

impl<T: QueryParam> QueryParam for [T] {
    fn write_sql(&self, sql: &mut String) {
        sql.push('[');
        for (index, value) in self.iter().enumerate() {
            if index > 0 {
                sql.push(',');
            }
            value.write_sql(sql);
        }
        sql.push(']');
    }
}

impl<T: QueryParam> QueryParam for Vec<T> {
    fn write_sql(&self, sql: &mut String) {
        self.as_slice().write_sql(sql);
    }
}

impl<T: QueryParam + ?Sized> QueryParam for &T {
    fn write_sql(&self, sql: &mut String) {
        (**self).write_sql(sql);
    }
}

// `?` is the next param, `??` is a literal `?`, and `?fields` is the columns of a struct row
pub(crate) fn build_sql(
    template: &str,
    params: &[&dyn QueryParam],
    row_type: Option<RowType>,
) -> Result<String, Exception> {
    let mut sql = String::with_capacity(template.len() + 64);
    let mut params = params.iter();
    let mut rest = template;
    while let Some((text, after)) = rest.split_once('?') {
        sql.push_str(text);
        if let Some(after) = after.strip_prefix('?') {
            sql.push('?');
            rest = after;
        } else if let Some(after) = after.strip_prefix("fields") {
            let Some(RowType::Struct(fields)) = row_type else {
                return Err(exception!("?fields requires a struct row"));
            };
            write_columns(&mut sql, fields.iter().map(|(name, _)| *name));
            rest = after;
        } else {
            params.next().ok_or_else(|| exception!("sql has more placeholders than params"))?.write_sql(&mut sql);
            rest = after;
        }
    }
    sql.push_str(rest);
    if params.next().is_some() {
        return Err(exception!("sql has fewer placeholders than params"));
    }
    Ok(sql)
}

// quoted, a column can be named as a keyword
pub(crate) fn write_columns<'a>(sql: &mut String, columns: impl Iterator<Item = &'a str>) {
    for (index, column) in columns.enumerate() {
        if index > 0 {
            sql.push(',');
        }
        write_str!(sql, "`{column}`");
    }
}

#[cfg(test)]
mod tests {
    use framework::time::Date;
    use framework::time::DateTime;

    use super::QueryParam;
    use super::build_sql;
    use crate::row::FieldType;
    use crate::row::RowType;
    use crate::types::Decimal64;

    const STRING: FieldType = FieldType::of::<String>();

    fn literal(param: &dyn QueryParam) -> String {
        let mut sql = String::new();
        param.write_sql(&mut sql);
        sql
    }

    #[test]
    fn write_param() {
        assert_eq!(literal(&r"it's a \ ?"), r"'it\'s a \\ ?'");
        assert_eq!(literal(&"世界\n".to_owned()), "'世界\n'");
        assert_eq!(literal(&i64::MIN), "-9223372036854775808");
        assert_eq!(literal(&true), "true");
        assert_eq!(literal(&Some(1)), "1");
        assert_eq!(literal(&None::<i32>), "NULL");
        assert_eq!(literal(&vec!["a", "b"]), "['a','b']");

        let date = Date::new(2026, 7, 15);
        assert_eq!(literal(&date), "'2026-07-15'");
        let date_time = DateTime::parse("2026-07-15T12:30:45.123Z").unwrap();
        assert_eq!(literal(&date_time), "'2026-07-15T12:30:45.123Z'");
        assert_eq!(literal(&Decimal64::<6>::from_f64(-0.000_001)), "'-0.000001'::Decimal64(6)");
    }

    #[test]
    fn build() {
        let sql = build_sql("SELECT a ?? b WHERE x = ? AND y = ?", &[&"?", &1], None).unwrap();
        assert_eq!(sql, "SELECT a ? b WHERE x = '?' AND y = 1");

        let row_type = Some(RowType::Struct(&[("id", STRING), ("type", STRING)]));
        assert_eq!(build_sql("SELECT ?fields FROM t", &[], row_type).unwrap(), "SELECT `id`,`type` FROM t");
        build_sql("SELECT ?fields FROM t", &[], Some(RowType::Value(STRING))).unwrap_err();
    }

    #[test]
    fn build_with_mismatched_params() {
        build_sql("SELECT ?, ?", &[&1], None).unwrap_err();
        build_sql("SELECT ?", &[&1, &2], None).unwrap_err();
    }
}
