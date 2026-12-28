use std::collections::HashMap;

use framework::exception::Exception;
use framework::time::Date;
use framework::time::DateTime;
use framework_macro::PostgresRow;
use framework_macro::e2e_test;
use framework_postgres::Json;
use framework_postgres::database;
use framework_postgres::error_code;
use framework_postgres::repository;
use postgres_test::client;
use uuid::Uuid;

#[derive(PostgresRow, Debug, PartialEq)]
#[table(name = "column_type_entity")]
struct ColumnTypeEntity {
    #[primary_key]
    #[column(name = "id")]
    id: Uuid,
    #[column(name = "int_col")]
    int_col: i32,
    #[column(name = "varchar_col")]
    varchar_col: String,
    #[column(name = "jsonb_col")]
    jsonb_col: Json<Vec<String>>,
    #[column(name = "json_col")]
    json_col: Option<Json<HashMap<String, i32>>>,
    // the column in the sql is not quoted, so the server returns it in lower case
    #[column(name = "camelCase")]
    camel_case: bool,
}

#[e2e_test]
async fn column_type() -> Result<(), Exception> {
    let db = client();
    database::execute(&db, "DROP TABLE IF EXISTS \"column_type_entity\"", &[]).await?;
    database::execute(
        &db,
        "CREATE TABLE \"column_type_entity\" (
            id          UUID PRIMARY KEY,
            int_col     INTEGER NOT NULL,
            varchar_col VARCHAR(10) NOT NULL,
            jsonb_col   JSONB NOT NULL,
            json_col    JSON,
            camelCase   BOOLEAN NOT NULL
        )",
        &[],
    )
    .await?;

    let entity = ColumnTypeEntity {
        id: Uuid::now_v7(),
        int_col: -1,
        varchar_col: "界".to_owned(),
        jsonb_col: Json(vec!["a".to_owned(), "b\"".to_owned()]),
        json_col: Some(Json(HashMap::from([("key".to_owned(), 1)]))),
        camel_case: true,
    };
    repository::insert(&db, &entity).await?;
    let conditions = vec![
        ColumnTypeEntity::ID.is_in(vec![entity.id, Uuid::nil()])?,
        ColumnTypeEntity::VARCHAR_COL.is_in(vec!["界".to_owned()])?,
        ColumnTypeEntity::JSONB_COL.eq(Json(vec!["a".to_owned(), "b\"".to_owned()])),
    ];
    assert_eq!(repository::select_one(&db, conditions).await?, Some(entity));

    let updated = repository::update(&db, vec![ColumnTypeEntity::JSON_COL.update(None)], vec![]).await?;
    assert_eq!(updated, 1);
    assert_eq!(repository::select_all::<ColumnTypeEntity>(&db, vec![]).await?[0].json_col, None);

    // the server reads every type as the one that was sent
    let sent: Option<String> = database::select_one(
        &db,
        "SELECT concat_ws(',', $1, $2, $3, $4, $5, $6, $7, $8)",
        &[
            &1_i32,
            &i64::MAX,
            &1.5,
            &true,
            &"text",
            &Date::new(1999, 12, 31),
            &DateTime::parse("2026-07-16T08:30:45.123456+08:00")?,
            &vec![Some(1_i64), None],
        ],
    )
    .await?;
    assert_eq!(
        sent.as_deref(),
        Some("1,9223372036854775807,1.5,t,text,1999-12-31,2026-07-16 00:30:45.123456+00,{1,NULL}")
    );

    // a type that does not match the column, or an unexpected null, is an error and not a wrong value
    let error = database::select_one::<i64>(&db, "SELECT 1.5::float8", &[]).await.unwrap_err();
    assert_eq!((error.code, error.message.as_str()), (Some(error_code::DB_ERROR), "failed to map row"));
    database::select_one::<i64>(&db, "SELECT 1::bigint WHERE 1 = $1", &[&2_i32]).await?;
    database::select_one::<i64>(&db, "SELECT NULL::bigint", &[]).await.unwrap_err();
    assert_eq!(database::select_one::<Option<i64>>(&db, "SELECT NULL::bigint", &[]).await?, Some(None));

    // more than the read buffer, in one value and in many rows
    let large = "x".repeat(1024 * 1024);
    let returned: Option<String> = database::select_one(&db, "SELECT $1", &[&large]).await?;
    assert!(returned.is_some_and(|value| value == large));
    let rows: Vec<i32> = database::select_all(&db, "SELECT generate_series(1, 100000)", &[]).await?;
    assert!(rows.into_iter().eq(1..=100_000));

    Ok(())
}
