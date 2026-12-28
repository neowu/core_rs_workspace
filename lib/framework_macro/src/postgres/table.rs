use proc_macro2::TokenStream;
use quote::quote;
use syn::Error;
use syn::Ident;
use syn::Result;
use syn::Visibility;

use crate::model::StructModel;

// what a row with #[table] has on top of being selected
pub(crate) fn build(model: StructModel) -> Result<TokenStream> {
    let model = parse_table(model)?;

    // a table without primary key cannot be inserted, since both insert_ignore and upsert need ON CONFLICT
    let insert_impl = if model.has_auto_increment_primary_key {
        insert_auto_increment_impl(&model)
    } else if model.has_primary_key {
        insert_impl(&model)
    } else {
        quote! {}
    };

    let table_impl = table_impl(&model);
    let fields_impl = fields_impl(&model);

    Ok(quote! {
        #insert_impl
        #table_impl
        #fields_impl
    })
}

struct TableModel {
    struct_ident: Ident,
    table: String,
    columns: Vec<ColumnModel>,
    has_primary_key: bool,
    has_auto_increment_primary_key: bool,
}

struct ColumnModel {
    field_ident: Ident,
    field_type: String,
    field_vis: Visibility,
    column: String,
    primary_key: bool,
    auto_increment: bool,
}

fn parse_table(model: StructModel) -> Result<TableModel> {
    let table = model.attr("table")?.string_meta_value("name")?;

    let mut columns = vec![];

    let mut primary_key_fields = 0;
    let mut found_auto_increment = false;

    for field in model.fields {
        let attr = field.optional_attr("primary_key");
        let primary_key = attr.is_some();
        let auto_increment = attr.is_some_and(|attr| attr.has_meta_path("auto_increment"));
        if primary_key {
            primary_key_fields += 1;
        }
        if auto_increment {
            if field.field_type != "Option<i64>" {
                return Err(Error::new_spanned(
                    &field.ident,
                    "#[primary_key(auto_increment)] field must have type `Option<i64>",
                ));
            }
            if found_auto_increment {
                return Err(Error::new_spanned(
                    &field.ident,
                    "only one #[primary_key(auto_increment)] field is allowed",
                ));
            }
            found_auto_increment = true;
        }

        if primary_key_fields > 1 && found_auto_increment {
            return Err(Error::new_spanned(
                &field.ident,
                "cannot mix #[primary_key] and #[primary_key(auto_increment)] fields",
            ));
        }

        let column = field.attr("column")?.string_meta_value("name")?;

        columns.push(ColumnModel {
            field_ident: field.ident,
            field_type: field.field_type,
            field_vis: field.vis,
            column,
            primary_key,
            auto_increment,
        });
    }

    Ok(TableModel {
        struct_ident: model.ident,
        table,
        columns,
        has_primary_key: primary_key_fields > 0,
        has_auto_increment_primary_key: found_auto_increment,
    })
}

fn insert_auto_increment_impl(model: &TableModel) -> TokenStream {
    let struct_ident = &model.struct_ident;
    let table = &model.table;
    let primary_key =
        &model.columns.iter().find(|column| column.auto_increment).expect("must have auto increment column").column;
    let insert_fields = model.columns.iter().filter(|column| !column.auto_increment).collect::<Vec<_>>();
    let insert_columns = insert_fields.iter().map(|column| column.column.as_str()).collect::<Vec<_>>().join(", ");
    let placeholders = (1..=insert_fields.len()).map(|i| format!("${i}")).collect::<Vec<_>>().join(", ");
    let sql = format!("INSERT INTO \"{table}\" ({insert_columns}) VALUES ({placeholders}) RETURNING {primary_key}");
    let params = insert_fields.iter().map(|column| {
        let field = &column.field_ident;
        quote! { &self.#field as &dyn framework_postgres::QueryParam, }
    });
    quote! {
        impl framework_postgres::InsertAutoIncrementRow for #struct_ident {
            const INSERT_SQL: &'static str = #sql;
            fn insert_params(&self) -> ::std::vec::Vec<&dyn framework_postgres::QueryParam> {
                vec![#(#params)*]
            }
        }
    }
}

fn insert_impl(model: &TableModel) -> TokenStream {
    let struct_ident = &model.struct_ident;
    let table = &model.table;
    let insert_columns = model.columns.iter().map(|column| column.column.as_str()).collect::<Vec<_>>().join(", ");
    let placeholders = (1..=model.columns.len()).map(|i| format!("${i}")).collect::<Vec<_>>().join(", ");
    let sql = format!("INSERT INTO \"{table}\" ({insert_columns}) VALUES ({placeholders})");

    let primary_key_columns: Vec<_> =
        model.columns.iter().filter(|column| column.primary_key).map(|column| column.column.as_str()).collect();

    let non_primary_key_fields: Vec<_> = model.columns.iter().filter(|column| !column.primary_key).collect();
    let update_set = non_primary_key_fields
        .iter()
        .map(|column| format!("{} = EXCLUDED.{}", column.column, column.column))
        .collect::<Vec<_>>()
        .join(", ");

    let sql_ignore = format!("{sql} ON CONFLICT DO NOTHING");
    // old is all null if inserted, a primary key column is never null otherwise
    let sql_upsert = format!(
        "{sql} ON CONFLICT ({}) DO UPDATE SET {update_set} RETURNING (old.{} IS NULL) AS inserted",
        primary_key_columns.join(", "),
        primary_key_columns[0]
    );

    let params: Vec<_> = model
        .columns
        .iter()
        .map(|column| {
            let field = &column.field_ident;
            quote! { &self.#field as &dyn framework_postgres::QueryParam, }
        })
        .collect();

    quote! {
        impl framework_postgres::InsertRow for #struct_ident {
            const INSERT_SQL: &'static str = #sql;
            const INSERT_IGNORE_SQL: &'static str = #sql_ignore;
            const UPSERT_SQL: &'static str = #sql_upsert;
            fn insert_params(&self) -> ::std::vec::Vec<&dyn framework_postgres::QueryParam> {
                vec![#(#params)*]
            }
        }
    }
}

fn table_impl(model: &TableModel) -> TokenStream {
    let struct_ident = &model.struct_ident;
    let table = &model.table;
    let all_columns = model.columns.iter().map(|column| column.column.as_str()).collect::<Vec<_>>().join(", ");
    let select_sql = format!("SELECT {all_columns} FROM \"{table}\"");

    quote! {
        impl framework_postgres::TableRow for #struct_ident {
            const TABLE: &'static str = #table;
            const SELECT_SQL: &'static str = #select_sql;
        }
    }
}

fn fields_impl(model: &TableModel) -> TokenStream {
    let struct_ident = &model.struct_ident;

    let consts = model.columns.iter().map(|column| {
        let const_ident =
            Ident::new(&column.field_ident.to_string().to_uppercase(), column.field_ident.span());
        let column_name = &column.column;
        let value_type = column_field_type(column);
        let vis = &column.field_vis;
        quote! {
            #vis const #const_ident: framework_postgres::Field<#struct_ident, #value_type> = framework_postgres::Field::__new(#column_name);
        }
    });

    quote! {
        impl #struct_ident {
            #(#consts)*
        }
    }
}

// `Field<E, V>` value type is the field type, except for an auto-increment key: it stores `Option<i64>`
// only because the id is unassigned before insert, the column itself is never null and is queried by `i64`.
fn column_field_type(column: &ColumnModel) -> TokenStream {
    let type_str = if column.auto_increment { "i64" } else { column.field_type.as_str() };
    type_str.parse().expect("parse cannot fail")
}

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::build;
    use crate::model::parse_struct;

    #[test]
    fn build_entity_with_assigned_id() {
        let source = quote! {
            #[derive(PostgresRow)]
            #[table(name = "test_entity")]
            struct TestEntity {
                #[primary_key]
                #[column(name = "id")]
                id: i32,
                #[column(name = "col1")]
                col1: String,
            }
        };

        let output = build(parse_struct(source).unwrap()).unwrap();

        assert_eq!(
            output.to_string(),
            quote! {
                impl framework_postgres::InsertRow for TestEntity {
                    const INSERT_SQL: &'static str = "INSERT INTO \"test_entity\" (id, col1) VALUES ($1, $2)";
                    const INSERT_IGNORE_SQL: &'static str = "INSERT INTO \"test_entity\" (id, col1) VALUES ($1, $2) ON CONFLICT DO NOTHING";
                    const UPSERT_SQL: &'static str = "INSERT INTO \"test_entity\" (id, col1) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET col1 = EXCLUDED.col1 RETURNING (old.id IS NULL) AS inserted";
                    fn insert_params(&self) -> ::std::vec::Vec<&dyn framework_postgres::QueryParam> {
                        vec![&self.id as &dyn framework_postgres::QueryParam, &self.col1 as &dyn framework_postgres::QueryParam,]
                    }
                }

                impl framework_postgres::TableRow for TestEntity {
                    const TABLE: &'static str = "test_entity";
                    const SELECT_SQL: &'static str = "SELECT id, col1 FROM \"test_entity\"";
                }

                impl TestEntity {
                    const ID: framework_postgres::Field<TestEntity, i32> = framework_postgres::Field::__new("id");
                    const COL1: framework_postgres::Field<TestEntity, String> = framework_postgres::Field::__new("col1");
                }
            }
            .to_string()
        );
    }

    #[test]
    fn build_entity_with_composite_id() {
        let source = quote! {
            #[derive(PostgresRow)]
            #[table(name = "test_entity")]
            pub struct TestEntity {
                #[primary_key]
                #[column(name = "id1")]
                pub id1: i32,
                #[primary_key]
                #[column(name = "id2")]
                pub(crate) id2: String,
                #[column(name = "col1")]
                col1: String,
            }
        };

        let output = build(parse_struct(source).unwrap()).unwrap();

        assert_eq!(
            output.to_string(),
            quote! {
                impl framework_postgres::InsertRow for TestEntity {
                    const INSERT_SQL: &'static str = "INSERT INTO \"test_entity\" (id1, id2, col1) VALUES ($1, $2, $3)";
                    const INSERT_IGNORE_SQL: &'static str = "INSERT INTO \"test_entity\" (id1, id2, col1) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING";
                    const UPSERT_SQL: &'static str = "INSERT INTO \"test_entity\" (id1, id2, col1) VALUES ($1, $2, $3) ON CONFLICT (id1, id2) DO UPDATE SET col1 = EXCLUDED.col1 RETURNING (old.id1 IS NULL) AS inserted";
                    fn insert_params(&self) -> ::std::vec::Vec<&dyn framework_postgres::QueryParam> {
                        vec![&self.id1 as &dyn framework_postgres::QueryParam, &self.id2 as &dyn framework_postgres::QueryParam, &self.col1 as &dyn framework_postgres::QueryParam,]
                    }
                }

                impl framework_postgres::TableRow for TestEntity {
                    const TABLE: &'static str = "test_entity";
                    const SELECT_SQL: &'static str = "SELECT id1, id2, col1 FROM \"test_entity\"";
                }

                impl TestEntity {
                    pub const ID1: framework_postgres::Field<TestEntity, i32> = framework_postgres::Field::__new("id1");
                    pub(crate) const ID2: framework_postgres::Field<TestEntity, String> = framework_postgres::Field::__new("id2");
                    const COL1: framework_postgres::Field<TestEntity, String> = framework_postgres::Field::__new("col1");
                }
            }
            .to_string()
        );
    }

    #[test]
    fn build_entity_with_auto_increment_id() {
        let source = quote! {
            #[derive(PostgresRow)]
            #[table(name = "test_entity")]
            struct TestEntity {
                #[primary_key(auto_increment)]
                #[column(name = "id")]
                id: Option<i64>,
                #[column(name = "col1")]
                col1: Option<String>,
            }
        };

        let output = build(parse_struct(source).unwrap()).unwrap();

        assert_eq!(
            output.to_string(),
            quote! {
                impl framework_postgres::InsertAutoIncrementRow for TestEntity {
                    const INSERT_SQL: &'static str = "INSERT INTO \"test_entity\" (col1) VALUES ($1) RETURNING id";
                    fn insert_params(&self) -> ::std::vec::Vec<&dyn framework_postgres::QueryParam> {
                        vec![&self.col1 as &dyn framework_postgres::QueryParam,]
                    }
                }

                impl framework_postgres::TableRow for TestEntity {
                    const TABLE: &'static str = "test_entity";
                    const SELECT_SQL: &'static str = "SELECT id, col1 FROM \"test_entity\"";
                }

                impl TestEntity {
                    const ID: framework_postgres::Field<TestEntity, i64> = framework_postgres::Field::__new("id");
                    const COL1: framework_postgres::Field<TestEntity, Option<String> > = framework_postgres::Field::__new("col1");
                }
            }
            .to_string()
        );
    }
}
