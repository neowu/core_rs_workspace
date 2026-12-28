use proc_macro2::Literal;
use proc_macro2::TokenStream;
use quote::quote;
use syn::Error;
use syn::Ident;
use syn::Result;

use crate::model;
use crate::model::StructModel;

pub(crate) fn build(tokens: TokenStream) -> Result<TokenStream> {
    let model = model::parse_struct(tokens)?;
    let table = model.optional_attr("table").map(|attr| attr.string_meta_value("name")).transpose()?;
    let columns = model
        .fields
        .iter()
        .map(|field| Ok((&field.ident, field.attr("column")?.string_meta_value("name")?)))
        .collect::<Result<Vec<_>>>()?;

    // a row that borrows points into the data it is inserted from, a selected row has nothing to point into
    let borrowed = model.generics.lifetimes().next().is_some();
    if table.is_none() && borrowed {
        return Err(Error::new_spanned(
            &model.ident,
            "a row without #[table] is only selected, so it must own its data and can't have a lifetime",
        ));
    }

    let insert_impl = table.map(|table| insert_impl(&model, &table, &columns));
    let select_impl = (!borrowed).then(|| select_impl(&model, &columns));
    Ok(quote! {
        #insert_impl
        #select_impl
    })
}

fn insert_impl(model: &StructModel, table: &str, columns: &[(&Ident, String)]) -> TokenStream {
    let ident = &model.ident;
    let (impl_generics, type_generics, where_clause) = model.generics.split_for_impl();
    let fields = columns.iter().map(|(field, _)| field);
    let names = columns.iter().map(|(_, name)| name);
    quote! {
        impl #impl_generics framework_clickhouse::InsertRow for #ident #type_generics #where_clause {
            const TABLE: &'static str = #table;
            const COLUMNS: &'static [&'static str] = &[#(#names),*];

            fn write_row(&self, writer: &mut framework_clickhouse::ColumnWriter) -> ::std::result::Result<(), framework::exception::Exception> {
                #(framework_clickhouse::WriteColumn::write_column(&self.#fields, writer)?;)*
                Ok(())
            }
        }
    }
}

fn select_impl(model: &StructModel, columns: &[(&Ident, String)]) -> TokenStream {
    let ident = &model.ident;
    let (impl_generics, type_generics, where_clause) = model.generics.split_for_impl();
    let fields = columns.iter().map(|(field, _)| field).collect::<Vec<_>>();
    let names = columns.iter().map(|(_, name)| name);
    let types = model.fields.iter().map(|field| &field.ty);
    let indexes = (0..columns.len()).map(Literal::usize_unsuffixed);
    // params are prefixed, since a variable is declared for each field
    quote! {
        impl #impl_generics framework_clickhouse::SelectRow for #ident #type_generics #where_clause {
            const TYPE: framework_clickhouse::RowType = framework_clickhouse::RowType::Struct(&[#((#names, framework_clickhouse::FieldType::of::<#types>())),*]);

            fn read_row(__reader: &mut framework_clickhouse::ColumnReader<'_>, __fields: &[usize]) -> ::std::result::Result<Self, framework::exception::Exception> {
                #(let mut #fields = None;)*
                for __field in __fields {
                    match *__field {
                        #(#indexes => #fields = Some(framework_clickhouse::ReadColumn::read_column(__reader)?),)*
                        _ => unreachable!(),
                    }
                }
                Ok(#ident {
                    #(#fields: #fields.expect("every field must have a column"),)*
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::build;

    #[test]
    fn build_table() {
        let source = quote! {
            #[derive(ClickHouseRow)]
            #[table(name = "test_entity")]
            struct TestEntity {
                #[column(name = "id")]
                id: String,
                #[column(name = "type")]
                kind: Option<i32>,
            }
        };

        let output = build(source).unwrap();

        assert_eq!(
            output.to_string(),
            quote! {
                impl framework_clickhouse::InsertRow for TestEntity {
                    const TABLE: &'static str = "test_entity";
                    const COLUMNS: &'static [&'static str] = &["id", "type"];

                    fn write_row(&self, writer: &mut framework_clickhouse::ColumnWriter) -> ::std::result::Result<(), framework::exception::Exception> {
                        framework_clickhouse::WriteColumn::write_column(&self.id, writer)?;
                        framework_clickhouse::WriteColumn::write_column(&self.kind, writer)?;
                        Ok(())
                    }
                }

                impl framework_clickhouse::SelectRow for TestEntity {
                    const TYPE: framework_clickhouse::RowType = framework_clickhouse::RowType::Struct(&[("id", framework_clickhouse::FieldType::of::<String>()), ("type", framework_clickhouse::FieldType::of::<Option<i32> >())]);

                    fn read_row(__reader: &mut framework_clickhouse::ColumnReader<'_>, __fields: &[usize]) -> ::std::result::Result<Self, framework::exception::Exception> {
                        let mut id = None;
                        let mut kind = None;
                        for __field in __fields {
                            match *__field {
                                0 => id = Some(framework_clickhouse::ReadColumn::read_column(__reader)?),
                                1 => kind = Some(framework_clickhouse::ReadColumn::read_column(__reader)?),
                                _ => unreachable!(),
                            }
                        }
                        Ok(TestEntity {
                            id: id.expect("every field must have a column"),
                            kind: kind.expect("every field must have a column"),
                        })
                    }
                }
            }
            .to_string()
        );
    }

    #[test]
    fn build_borrowed_table() {
        let source = quote! {
            #[table(name = "test_entity")]
            struct TestEntity<'a> {
                #[column(name = "id")]
                id: &'a str,
            }
        };

        let output = build(source).unwrap().to_string();

        assert!(output.starts_with("impl < 'a > framework_clickhouse :: InsertRow for TestEntity < 'a > {"));
        assert!(!output.contains("SelectRow"));
    }

    #[test]
    fn build_without_table() {
        let source = quote! {
            struct Total {
                #[column(name = "total")]
                total: i64,
            }
        };

        let output = build(source).unwrap().to_string();

        assert!(output.starts_with("impl framework_clickhouse :: SelectRow for Total {"));
        assert!(!output.contains("InsertRow"));
    }

    #[test]
    fn build_borrowed_without_table() {
        let source = quote! {
            struct Total<'a> {
                #[column(name = "app")]
                app: &'a str,
            }
        };

        let error = build(source).unwrap_err();
        assert_eq!(
            error.to_string(),
            "a row without #[table] is only selected, so it must own its data and can't have a lifetime"
        );
    }

    #[test]
    fn build_without_column() {
        let source = quote! {
            #[table(name = "test_entity")]
            struct TestEntity {
                id: String,
            }
        };

        let error = build(source).unwrap_err();
        assert_eq!(error.to_string(), "can not find column attribute");
    }
}
