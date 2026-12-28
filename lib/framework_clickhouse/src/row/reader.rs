use framework::exception;
use framework::exception::Exception;
use framework::log;

use super::RowType;
use super::SelectRow;
use crate::column::ColumnReader;

// data is in the RowBinaryWithNamesAndTypes format, the names of the columns, their types and the rows
pub(crate) fn read_rows<T: SelectRow>(data: &[u8], limit: usize) -> Result<Vec<T>, Exception> {
    let mut reader = ColumnReader { data };
    let count = reader.read_len()?;
    let mut columns = vec![];
    for _ in 0..count {
        columns.push((reader.read_str()?, ""));
    }
    for (_, column_type) in &mut columns {
        *column_type = reader.read_str()?;
    }
    let Some(fields) = match_columns(T::TYPE, &columns) else {
        // not in the message, which becomes the error response of an api
        log!("row_type={:?}, columns={columns:?}", T::TYPE);
        return Err(exception!("row type does not match columns"));
    };

    let mut rows = vec![];
    while !reader.data.is_empty() && rows.len() < limit {
        rows.push(T::read_row(&mut reader, &fields)?);
    }
    Ok(rows)
}

// the index of the field each column is for, a struct has exactly one column per field. A row does not describe
// itself, one of another shape or type would be read as wrong values
fn match_columns(row_type: RowType, columns: &[(&str, &str)]) -> Option<Vec<usize>> {
    match row_type {
        RowType::Struct(types) => {
            let fields = columns
                .iter()
                .map(|(column, column_type)| {
                    types.iter().position(|(name, field_type)| name == column && field_type.matches(column_type))
                })
                .collect::<Option<Vec<_>>>()?;
            let matched = fields.len() == types.len() && (0..types.len()).all(|field| fields.contains(&field));
            matched.then_some(fields)
        }
        RowType::Value(field_type) => match columns {
            [(_, column_type)] if field_type.matches(column_type) => Some(vec![]),
            _ => None,
        },
    }
}

#[cfg(test)]
mod tests {
    use framework::exception::Exception;

    use super::RowType;
    use super::SelectRow;
    use super::match_columns;
    use super::read_rows;
    use crate::column::ColumnReader;
    use crate::row::FieldType;

    const TYPE: RowType = RowType::Struct(&[("id", FieldType::of::<String>()), ("type", FieldType::of::<bool>())]);

    #[test]
    fn match_struct() {
        const ID: (&str, &str) = ("id", "LowCardinality(String)");
        const KIND: (&str, &str) = ("type", "Bool");

        assert_eq!(match_columns(TYPE, &[ID, KIND]), Some(vec![0, 1]));
        assert_eq!(match_columns(TYPE, &[KIND, ID]), Some(vec![1, 0]));
        assert_eq!(match_columns(TYPE, &[ID]), None);
        assert_eq!(match_columns(TYPE, &[ID, ID]), None);
        assert_eq!(match_columns(TYPE, &[ID, ("kind", "Bool")]), None);
        assert_eq!(match_columns(TYPE, &[ID, KIND, KIND]), None);
        assert_eq!(match_columns(TYPE, &[ID, ("type", "Int32")]), None);
    }

    #[test]
    fn read_struct_in_column_order() {
        #[derive(Debug, PartialEq)]
        struct Fields(Vec<usize>, bool);

        impl SelectRow for Fields {
            const TYPE: RowType = TYPE;

            fn read_row(reader: &mut ColumnReader<'_>, fields: &[usize]) -> Result<Fields, Exception> {
                Ok(Fields(fields.to_vec(), bool::read_row(reader, &[])?))
            }
        }

        let data = b"\x02\x04type\x02id\x04Bool\x06String\x01\x00";
        let rows: Vec<Fields> = read_rows(data, usize::MAX).unwrap();
        assert_eq!(rows, [Fields(vec![1, 0], true), Fields(vec![1, 0], false)]);
        assert_eq!(read_rows::<Fields>(data, 1).unwrap().len(), 1);
    }

    #[test]
    fn read_value() {
        let rows: Vec<Vec<bool>> = read_rows(b"\x01\x01a\x0bArray(Bool)\x02\x01\x00\x00", usize::MAX).unwrap();
        assert_eq!(rows, [vec![true, false], vec![]]);

        assert!(read_rows::<String>(b"\x01\x01a\x06String", usize::MAX).unwrap().is_empty());
    }

    #[test]
    fn reject_mismatched_columns() {
        let error = read_rows::<bool>(b"\x01\x01a\x06String", usize::MAX).unwrap_err();
        assert_eq!(error.message, "row type does not match columns");
        read_rows::<String>(b"\x02\x01a\x01b\x06String\x06String", usize::MAX).unwrap_err();
        // checked without a row too
        read_rows::<i64>(b"\x01\x01a\x07Float64", usize::MAX).unwrap_err();
    }
}
