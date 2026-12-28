use proc_macro2::Literal;
use proc_macro2::TokenStream;
use quote::quote;
use syn::Error;
use syn::Result;

use crate::model;
use crate::model::StructModel;
use crate::postgres::table;

pub(crate) fn build(tokens: TokenStream) -> Result<TokenStream> {
    let model = model::parse_struct(tokens)?;
    let select_impl = select_impl(&model)?;
    let table_impl = if model.optional_attr("table").is_some() {
        table::build(model)?
    } else if let Some(field) = model.fields.iter().find(|field| field.optional_attr("primary_key").is_some()) {
        return Err(Error::new_spanned(&field.ident, "a row with #[primary_key] must have #[table(name = \"..\")]"));
    } else {
        quote! {}
    };
    Ok(quote! {
        #select_impl
        #table_impl
    })
}

fn select_impl(model: &StructModel) -> Result<TokenStream> {
    let ident = &model.ident;
    let columns =
        model.fields.iter().map(|field| field.attr("column")?.string_meta_value("name")).collect::<Result<Vec<_>>>()?;
    let types = model.fields.iter().map(|field| &field.ty);
    let fields = model.fields.iter().map(|field| &field.ident);
    let indexes = (0..columns.len()).map(Literal::usize_unsuffixed);
    Ok(quote! {
        impl framework_postgres::SelectRow for #ident {
            const TYPE: framework_postgres::RowType = framework_postgres::RowType::Struct(&[#((#columns, framework_postgres::FieldType::of::<#types>())),*]);

            fn read_row(row: &framework_postgres::RowValues<'_>) -> ::std::result::Result<#ident, framework::exception::Exception> {
                Ok(#ident {
                    #(#fields: row.read(#indexes)?,)*
                })
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::build;

    #[test]
    fn build_query_result() {
        let source = quote! {
            #[derive(PostgresRow)]
            struct TableStats {
                #[column(name = "schema")]
                schema: String,
                #[column(name = "relkind")]
                kind: String,
                #[column(name = "size")]
                size: i64,
            }
        };

        let output = build(source).unwrap();

        assert_eq!(
            output.to_string(),
            quote! {
                impl framework_postgres::SelectRow for TableStats {
                    const TYPE: framework_postgres::RowType = framework_postgres::RowType::Struct(&[("schema", framework_postgres::FieldType::of::<String>()), ("relkind", framework_postgres::FieldType::of::<String>()), ("size", framework_postgres::FieldType::of::<i64>())]);

                    fn read_row(row: &framework_postgres::RowValues<'_>) -> ::std::result::Result<TableStats, framework::exception::Exception> {
                        Ok(TableStats {
                            schema: row.read(0)?,
                            kind: row.read(1)?,
                            size: row.read(2)?,
                        })
                    }
                }
            }
            .to_string()
        );
    }

    #[test]
    fn build_without_column() {
        let source = quote! {
            #[derive(PostgresRow)]
            struct TableStats {
                #[column(name = "schema")]
                schema: String,
                size: i64,
            }
        };

        let error = build(source).unwrap_err();
        assert_eq!(error.to_string(), "can not find column attribute");
    }

    #[test]
    fn build_table() {
        let source = quote! {
            #[table(name = "test_entity")]
            struct TestEntity {
                #[primary_key]
                #[column(name = "id")]
                id: i32,
            }
        };

        let output = build(source).unwrap().to_string();

        assert!(output.starts_with("impl framework_postgres :: SelectRow for TestEntity {"));
        assert!(output.contains("impl framework_postgres :: InsertRow for TestEntity {"));
        assert!(output.contains("impl framework_postgres :: TableRow for TestEntity {"));
    }

    #[test]
    fn build_primary_key_without_table() {
        let source = quote! {
            struct TestEntity {
                #[primary_key]
                #[column(name = "id")]
                id: i32,
            }
        };

        let error = build(source).unwrap_err();
        assert_eq!(error.to_string(), "a row with #[primary_key] must have #[table(name = \"..\")]");
    }
}
