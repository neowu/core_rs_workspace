use std::collections::HashMap;

use clickhouse_test::client;
use framework::exception::Exception;
use framework_clickhouse::ClickHouse;
use framework_macro::ClickHouseRow;
use framework_macro::e2e_test;

#[derive(ClickHouseRow, Debug, PartialEq)]
#[table(name = "map_entity")]
struct MapEntity {
    #[column(name = "id")]
    id: String,
    #[column(name = "context")]
    context: HashMap<String, String>,
    #[column(name = "multi_context")]
    multi_context: HashMap<String, Vec<String>>,
    #[column(name = "stats")]
    stats: HashMap<String, u64>,
}

// ordered pairs are written the same as a map, and keep what a HashMap can't hold
#[derive(ClickHouseRow)]
#[table(name = "map_entity")]
struct PairsEntity<'a> {
    #[column(name = "id")]
    id: &'a str,
    #[column(name = "context")]
    context: &'a [(&'a str, &'a str)],
}

#[derive(ClickHouseRow)]
struct MapText {
    #[column(name = "text")]
    text: String,
    #[column(name = "path")]
    path: String,
}

async fn setup_schema(clickhouse: &ClickHouse) -> Result<(), Exception> {
    clickhouse.execute("DROP TABLE IF EXISTS map_entity", &[]).await?;
    clickhouse
        .execute(
            "CREATE TABLE IF NOT EXISTS map_entity (
                    id              String,
                    context         Map(LowCardinality(String), String),
                    multi_context   Map(String, Array(String)),
                    stats           Map(String, UInt64)
                ) ENGINE = MergeTree ORDER BY (id)",
            &[],
        )
        .await?;
    Ok(())
}

#[e2e_test]
async fn map() -> Result<(), Exception> {
    let clickhouse = client();

    setup_schema(&clickhouse).await?;

    let entities = [
        MapEntity {
            id: "1".to_owned(),
            context: HashMap::from([("url".to_owned(), "/health".to_owned()), ("method".to_owned(), "GET".to_owned())]),
            multi_context: HashMap::from([
                ("client".to_owned(), vec!["a".to_owned(), "b".to_owned()]),
                ("empty".to_owned(), vec![]),
            ]),
            stats: HashMap::from([("elapsed".to_owned(), 42), ("db_count".to_owned(), u64::MAX)]),
        },
        // a Map column is not nullable, so an entity with nothing to say writes empty maps
        MapEntity { id: "2".to_owned(), context: HashMap::new(), multi_context: HashMap::new(), stats: HashMap::new() },
    ];
    clickhouse.insert(&entities).await?;

    let stored = clickhouse.select_all::<MapEntity>("SELECT ?fields FROM map_entity ORDER BY id", &[]).await?;
    assert_eq!(stored, entities);

    // clickhouse stores a Map as an array of tuples, so the order and a repeated key are kept, and a lookup
    // finds the first. log processors rely on this for a context key an action set twice
    let entity = PairsEntity { id: "3", context: &[("path", "/b"), ("path", "/a"), ("a", "1")] };
    clickhouse.insert(&[entity]).await?;

    let map = clickhouse
        .select_one::<MapText>(
            "SELECT toString(context) AS text, context['path'] AS path FROM map_entity WHERE id = ?",
            &[&"3"],
        )
        .await?
        .unwrap();
    assert_eq!(map.text, "{'path':'/b','path':'/a','a':'1'}");
    assert_eq!(map.path, "/b");

    Ok(())
}
