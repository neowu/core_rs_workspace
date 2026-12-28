use framework::exception;
use framework::exception::Exception;
use framework::log;

use super::RowType;
use super::RowValues;
use super::SelectRow;
use crate::message::Body;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Column {
    name: String,
    oid: u32,
}

pub(crate) fn read_columns(mut body: Body<'_>) -> Result<Vec<Column>, Exception> {
    let count = body.u16()?;
    let mut columns = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let name = body.string()?;
        body.bytes(6)?; // table oid, column index
        let oid = body.u32()?;
        body.bytes(8)?; // type size, type modifier, format
        columns.push(Column { name, oid });
    }
    Ok(columns)
}

// receives the result of a statement as it is read. It keeps an error to itself: the rest of the result must be read
// anyway, for the connection to be used again
pub(crate) trait RowHandler: Send {
    fn columns(&mut self, columns: &[Column]);
    fn row(&mut self, body: Body<'_>);
}

pub(crate) struct Discard;

impl RowHandler for Discard {
    fn columns(&mut self, _columns: &[Column]) {}

    fn row(&mut self, _body: Body<'_>) {}
}

pub(crate) struct RowReader<T> {
    rows: Result<Vec<T>, Exception>,
    limit: usize,
    // the column of each field
    fields: Vec<usize>,
    // reused by every row
    values: Vec<Option<(usize, usize)>>,
}

impl<T: SelectRow> RowReader<T> {
    pub(crate) const fn new(limit: usize) -> RowReader<T> {
        RowReader { rows: Ok(vec![]), limit, fields: vec![], values: vec![] }
    }

    pub(crate) fn into_rows(self) -> Result<Vec<T>, Exception> {
        self.rows
    }

    fn read(&mut self, mut body: Body<'_>) -> Result<T, Exception> {
        let count = body.u16()?;
        let data = body.data;
        self.values.clear();
        for _ in 0..count {
            let size = body.i32()?;
            let value = if let Ok(size) = usize::try_from(size) {
                let start = data.len() - body.data.len();
                body.bytes(size)?;
                Some((start, start + size))
            } else {
                None
            };
            self.values.push(value);
        }
        T::read_row(&RowValues { data, values: &self.values, fields: &self.fields })
    }
}

impl<T: SelectRow + Send> RowHandler for RowReader<T> {
    fn columns(&mut self, columns: &[Column]) {
        if let Some(fields) = match_columns(T::TYPE, columns) {
            self.fields = fields;
        } else {
            // not in the message, which becomes the error response of an api
            log!("row_type={:?}, columns={columns:?}", T::TYPE);
            self.rows = Err(exception!("row type does not match columns"));
        }
    }

    fn row(&mut self, body: Body<'_>) {
        if self.rows.as_ref().is_ok_and(|rows| rows.len() < self.limit) {
            let row = self.read(body);
            match (row, &mut self.rows) {
                (Ok(row), Ok(rows)) => rows.push(row),
                (Err(err), _) => self.rows = Err(err),
                _ => {}
            }
        }
    }
}

// the column of each field, checked once per query. A value does not describe itself, one of another type would be
// read as a wrong one
fn match_columns(row_type: RowType, columns: &[Column]) -> Option<Vec<usize>> {
    match row_type {
        RowType::Struct(fields) => fields
            .iter()
            .map(|(name, field_type)| {
                // an unquoted name in sql is folded to lower case, so it may differ from the one in #[column]
                let index = columns
                    .iter()
                    .position(|column| column.name == *name)
                    .or_else(|| columns.iter().position(|column| column.name.eq_ignore_ascii_case(name)))?;
                (field_type.matches)(columns[index].oid).then_some(index)
            })
            .collect(),
        RowType::Value(field_type) => {
            let column = columns.first()?;
            (field_type.matches)(column.oid).then(|| vec![0])
        }
    }
}

#[cfg(test)]
mod tests {
    use framework::exception::Exception;

    use super::Body;
    use super::Column;
    use super::RowHandler as _;
    use super::RowReader;
    use super::match_columns;
    use super::read_columns;
    use crate::row::FieldType;
    use crate::row::RowType;
    use crate::row::RowValues;
    use crate::row::SelectRow;

    #[derive(Debug, PartialEq)]
    struct Entity {
        id: i32,
        name: Option<String>,
    }

    impl SelectRow for Entity {
        const TYPE: RowType =
            RowType::Struct(&[("id", FieldType::of::<i32>()), ("userName", FieldType::of::<Option<String>>())]);

        fn read_row(row: &RowValues<'_>) -> Result<Entity, Exception> {
            Ok(Entity { id: row.read(0)?, name: row.read(1)? })
        }
    }

    fn column(name: &str, oid: u32) -> Column {
        Column { name: name.to_owned(), oid }
    }

    #[test]
    fn columns() {
        let data = b"\0\x02id\0\0\0\0\x01\0\x01\0\0\0\x17\0\x04\xff\xff\xff\xff\0\0n\0\0\0\0\0\0\0\0\0\0\x19\xff\xff\xff\xff\xff\xff\0\0";
        assert_eq!(read_columns(Body { data }).unwrap(), [column("id", 23), column("n", 25)]);
        read_columns(Body { data: &data[..20] }).unwrap_err();
    }

    #[test]
    fn match_struct() {
        let matched = |columns: &[Column]| match_columns(Entity::TYPE, columns);
        assert_eq!(matched(&[column("username", 1043), column("other", 1), column("id", 23)]), Some(vec![2, 0]));
        assert_eq!(matched(&[column("username", 25), column("userName", 25), column("id", 23)]), Some(vec![2, 1]));
        assert_eq!(matched(&[column("id", 23)]), None);
        assert_eq!(matched(&[column("id", 20), column("username", 25)]), None);
    }

    #[test]
    fn read_struct() {
        let mut reader = RowReader::<Entity>::new(2);
        reader.columns(&[column("username", 25), column("id", 23)]);
        reader.row(Body { data: b"\0\x02\0\0\0\x01a\0\0\0\x04\0\0\0\x01" });
        reader.row(Body { data: b"\0\x02\xff\xff\xff\xff\0\0\0\x04\0\0\0\x02" });
        reader.row(Body { data: b"over the limit" });
        assert_eq!(
            reader.into_rows().unwrap(),
            [Entity { id: 1, name: Some("a".to_owned()) }, Entity { id: 2, name: None }]
        );
    }

    #[test]
    fn read_unexpected_null() {
        let mut reader = RowReader::<i32>::new(2);
        reader.columns(&[column("id", 23)]);
        reader.row(Body { data: b"\0\x01\xff\xff\xff\xff" });
        reader.row(Body { data: b"\0\x01\0\0\0\x04\0\0\0\x01" });
        assert_eq!(reader.into_rows().unwrap_err().message, "failed to read column, index=0");
    }

    #[test]
    fn mismatched_type() {
        let mut reader = RowReader::<i32>::new(1);
        reader.columns(&[column("id", 20)]);
        reader.row(Body { data: b"\0\x01\0\0\0\x08\0\0\0\0\0\0\0\x01" });
        assert_eq!(reader.into_rows().unwrap_err().message, "row type does not match columns");
    }
}
