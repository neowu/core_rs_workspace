use std::fmt::Debug;

use clickhouse_test::client;
use framework::exception::Exception;
use framework::time::DateTime;
use framework_clickhouse::ClickHouse;
use framework_clickhouse::SelectRow;
use framework_clickhouse::types::Decimal64;
use framework_macro::Enum8;
use framework_macro::Row;
use framework_macro::e2e_test;

#[derive(Enum8, Debug, Clone, PartialEq)]
enum Level {
    Ok = 1,
    Warn = 2,
    Error = 3,
}

#[derive(Row, Debug, Clone, PartialEq)]
#[table(name = "entity")]
struct Entity {
    #[column(name = "id")]
    id: String,
    #[column(name = "count")]
    count: i32,
    #[column(name = "tags")]
    tags: Vec<String>,
    #[column(name = "levels")]
    levels: Vec<Level>,
}

#[derive(Row)]
#[table(name = "entity")]
struct Unknown {
    #[column(name = "unknown_id")]
    unknown_id: i32,
}

#[derive(Row)]
#[table(name = "not_existed")]
struct NotExisted {
    #[column(name = "id")]
    id: i32,
}

// a query result, it has no table
#[derive(Row, Debug, PartialEq)]
struct TagCount {
    #[column(name = "tag")]
    name: String,
    #[column(name = "total")]
    count: u64,
}

// the columns as the server renders them
#[derive(Row)]
struct EntityText {
    #[column(name = "count")]
    count: String,
    #[column(name = "tags")]
    tags: String,
    #[column(name = "levels")]
    levels: String,
}

async fn setup_schema(clickhouse: &ClickHouse) -> Result<(), Exception> {
    clickhouse.execute("DROP TABLE IF EXISTS entity", &[]).await?;
    clickhouse
        .execute(
            "CREATE TABLE IF NOT EXISTS entity (
                    id          String,
                    count       Int32,
                    tags        Array(LowCardinality(String)),
                    levels      Array(Enum8('OK' = 1, 'WARN' = 2, 'ERROR' = 3))
                ) ENGINE = MergeTree ORDER BY (id)",
            &[],
        )
        .await?;
    Ok(())
}

#[e2e_test]
async fn entity() -> Result<(), Exception> {
    let clickhouse = client();

    setup_schema(&clickhouse).await?;

    let entities = [
        Entity {
            id: "1".to_owned(),
            count: 42,
            tags: vec!["alpha".to_owned(), "beta".to_owned()],
            levels: vec![Level::Warn, Level::Error],
        },
        // the bounds of Int32 and the empty array both round trip
        Entity { id: "2".to_owned(), count: i32::MIN, tags: vec![], levels: vec![Level::Ok] },
        Entity { id: "3".to_owned(), count: i32::MAX, tags: vec![String::new()], levels: vec![] },
    ];
    clickhouse.insert(&entities).await?;

    for expected in &entities {
        let entity =
            clickhouse.select_one::<Entity>("SELECT ?fields FROM entity WHERE id = ?", &[&expected.id]).await?.unwrap();
        assert_eq!(entity, *expected);
    }

    for entity in clickhouse.select_all::<Entity>("SELECT ?fields FROM entity ORDER BY id ASC", &[]).await? {
        let expected = entities.iter().find(|e| e.id == entity.id).unwrap();
        assert_eq!(entity, *expected);
    }

    // toString() renders what the server sees, so a wrong enum mapping or array element type
    // fails here even though the symmetric round trip above would still pass
    let text = clickhouse
        .select_one::<EntityText>(
            "SELECT toString(count) AS count, toString(tags) AS tags, toString(levels) AS levels FROM entity WHERE id = ?",
            &[&"1"],
        )
        .await?
        .unwrap();
    assert_eq!(text.count, "42");
    assert_eq!(text.tags, "['alpha','beta']");
    assert_eq!(text.levels, "['WARN','ERROR']");

    let text = clickhouse
        .select_one::<EntityText>(
            "SELECT toString(count) AS count, toString(tags) AS tags, toString(levels) AS levels FROM entity WHERE id = ?",
            &[&"2"],
        )
        .await?
        .unwrap();
    assert_eq!(text.count, "-2147483648");
    assert_eq!(text.tags, "[]");
    assert_eq!(text.levels, "['OK']");

    // params bind by value, so an Int32 column and an Array(String) element both match on the rust side
    let entity = clickhouse
        .select_one::<Entity>("SELECT ?fields FROM entity WHERE count = ? AND has(tags, ?)", &[&42_i32, &"alpha"])
        .await?
        .unwrap();
    assert_eq!(entity, entities[0]);

    // columns are matched with the fields by name, the order can differ
    let entity = clickhouse
        .select_one::<Entity>("SELECT levels, tags, count, id FROM entity WHERE id = ?", &[&"1"])
        .await?
        .unwrap();
    assert_eq!(entity, entities[0]);

    let entity = clickhouse.select_one::<Entity>("SELECT ?fields FROM entity WHERE id = ?", &[&"none"]).await?;
    assert_eq!(entity, None);

    let tags = clickhouse
        .select_all::<TagCount>(
            "SELECT arrayJoin(tags) AS tag, count() AS total FROM entity WHERE tag != '' GROUP BY tag ORDER BY tag",
            &[],
        )
        .await?;
    assert_eq!(tags, [TagCount { name: "alpha".to_owned(), count: 1 }, TagCount { name: "beta".to_owned(), count: 1 }]);

    // what sql gives a meaning to stays a value
    let text = r"it's \ 100% ? & 世界";
    assert_eq!(clickhouse.select_one::<String>("SELECT ?", &[&text]).await?.unwrap(), text);

    insert_batch(&clickhouse).await?;
    errors(&clickhouse).await
}

// larger than the buffer of the row writer, so the body has several compressed blocks
async fn insert_batch(clickhouse: &ClickHouse) -> Result<(), Exception> {
    let entities: Vec<Entity> = (0..20_000)
        .map(|i| Entity { id: format!("batch-{i:08}"), count: i, tags: vec![i.to_string()], levels: vec![Level::Ok] })
        .collect();
    clickhouse.insert(&entities).await?;

    let stored =
        clickhouse.select_all::<Entity>("SELECT ?fields FROM entity WHERE id LIKE 'batch-%' ORDER BY id", &[]).await?;
    assert_eq!(stored, entities);

    clickhouse.insert::<Entity>(&[]).await
}

// has the bytes of another type, which would be a wrong value
async fn select_mismatched_type<T: SelectRow + Debug>(clickhouse: &ClickHouse, sql: &str) {
    let error = clickhouse.select_one::<T>(sql, &[]).await.expect_err("must fail");
    assert_eq!(error.message, "row type does not match columns", "{sql}");
}

// the message has only the exception name, the text of the server is in the source
async fn errors(clickhouse: &ClickHouse) -> Result<(), Exception> {
    let error = clickhouse.execute("SELECT * FROM not_existed", &[]).await.expect_err("must fail");
    assert_eq!(error.message, "failed to call clickhouse, error=UNKNOWN_TABLE");
    assert!(error.to_string().contains("DB::Exception"));

    // fails after rows were produced
    let error = clickhouse
        .select_all::<i32>("SELECT throwIf(number = 1000000) FROM numbers(2000000)", &[])
        .await
        .expect_err("must fail");
    assert_eq!(error.message, "failed to call clickhouse, error=FUNCTION_THROW_IF_VALUE_IS_NON_ZERO");

    let error = clickhouse.select_all::<Entity>("SELECT id, count FROM entity", &[]).await.expect_err("must fail");
    assert_eq!(error.message, "row type does not match columns");

    // a value the enum doesn't have means it diverged from the table
    let error =
        clickhouse.select_one::<Level>("SELECT CAST(4 AS Enum8('UNKNOWN' = 4))", &[]).await.expect_err("must fail");
    assert_eq!(error.message, "unknown enum value, value=4");

    select_mismatched_type::<i64>(clickhouse, "SELECT avg(count) FROM entity").await;
    select_mismatched_type::<i64>(clickhouse, "SELECT count() FROM entity").await;
    select_mismatched_type::<i64>(clickhouse, "SELECT toInt32(1)").await;
    select_mismatched_type::<String>(clickhouse, "SELECT toNullable('a')").await;
    select_mismatched_type::<Option<String>>(clickhouse, "SELECT 'a'").await;
    select_mismatched_type::<DateTime>(clickhouse, "SELECT now64(6)").await;
    select_mismatched_type::<Decimal64<3>>(clickhouse, "SELECT toDecimal64(1, 6)").await;
    select_mismatched_type::<TagCount>(clickhouse, "SELECT 'a' AS tag, avg(1) AS total").await;

    let error = clickhouse.select_one::<Entity>("SELECT ?fields FROM entity", &[]).await.expect_err("must fail");
    assert_eq!(error.message, "failed to select one, error=MORE_THAN_ONE_ROW");

    let error = clickhouse.insert(&[NotExisted { id: 1 }]).await.expect_err("must fail");
    assert_eq!(error.message, "failed to call clickhouse, error=UNKNOWN_TABLE");
    let error = clickhouse.insert(&[Unknown { unknown_id: 1 }]).await.expect_err("must fail");
    assert!(error.message.starts_with("failed to call clickhouse, error="), "{error}");

    // the connection is still good after an error
    assert_eq!(clickhouse.select_one::<i32>("SELECT toInt32(1)", &[]).await?, Some(1));
    Ok(())
}
