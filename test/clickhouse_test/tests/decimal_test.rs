use clickhouse_test::client;
use framework::exception::Exception;
use framework_clickhouse::ClickHouse;
use framework_clickhouse::types::Decimal64;
use framework_macro::ClickHouseRow;
use framework_macro::e2e_test;

#[derive(ClickHouseRow, Debug, Clone, PartialEq)]
#[table(name = "decimal_entity")]
struct DecimalEntity {
    #[column(name = "id")]
    id: String,
    #[column(name = "decimal")]
    decimal: Decimal64<6>,
}

#[derive(ClickHouseRow)]
struct Summary {
    #[column(name = "sum")]
    sum: Decimal64<6>,
    #[column(name = "avg")]
    avg: Decimal64<6>,
    #[column(name = "count")]
    count: u64,
}

async fn setup_schema(clickhouse: &ClickHouse) -> Result<(), Exception> {
    clickhouse.execute("DROP TABLE IF EXISTS decimal_entity", &[]).await?;
    clickhouse
        .execute(
            "CREATE TABLE IF NOT EXISTS decimal_entity (
                    id          String,
                    decimal     Decimal64(6)
                ) ENGINE = MergeTree ORDER BY (id)",
            &[],
        )
        .await?;
    Ok(())
}

#[e2e_test]
async fn decimal() -> Result<(), Exception> {
    let clickhouse = client();

    setup_schema(&clickhouse).await?;

    let entities = [
        DecimalEntity { id: "1".to_owned(), decimal: Decimal64::from_f64(12.345_678) },
        // the smallest magnitude the scale can carry, on the negative side
        DecimalEntity { id: "2".to_owned(), decimal: Decimal64::from_f64(-0.000_001) },
    ];
    clickhouse.insert(&entities).await?;

    let entity = clickhouse
        .select_one::<DecimalEntity>("SELECT ?fields FROM decimal_entity WHERE id = ?", &[&"1"])
        .await?
        .unwrap();
    assert_eq!(entity, entities[0]);
    assert_eq!(entity.decimal.to_f64(), entities[0].decimal.to_f64());

    // toString() renders what the server sees, so a wrong scale fails here
    // even though the symmetric round trip above would still pass
    let decimal = clickhouse
        .select_one::<String>("SELECT toString(decimal) FROM decimal_entity WHERE id = ?", &[&"1"])
        .await?
        .unwrap();
    assert_eq!(decimal, "12.345678");

    // a param binds as the decimal value, not as the raw scaled integer
    let entity = clickhouse
        .select_one::<DecimalEntity>(
            "SELECT ?fields FROM decimal_entity WHERE decimal = ? AND decimal > ?",
            &[&entities[0].decimal, &entities[1].decimal],
        )
        .await?
        .unwrap();
    assert_eq!(entity, entities[0]);

    let entity = clickhouse
        .select_one::<DecimalEntity>("SELECT ?fields FROM decimal_entity WHERE id = ?", &[&"2"])
        .await?
        .unwrap();
    assert_eq!(entity, entities[1]);

    let decimal = clickhouse
        .select_one::<String>("SELECT toString(decimal) FROM decimal_entity WHERE id = ?", &[&"2"])
        .await?
        .unwrap();
    assert_eq!(decimal, "-0.000001");

    // aggregates return a 128 bit decimal and a Float64, sql converts them to a supported type
    let summary = clickhouse
        .select_one::<Summary>(
            "SELECT toDecimal64(sum(decimal), 6) AS sum, toDecimal64(avg(decimal), 6) AS avg, count() AS count FROM decimal_entity",
            &[],
        )
        .await?
        .unwrap();
    assert_eq!(summary.sum, Decimal64::from_f64(12.345_677));
    assert_eq!(summary.avg, Decimal64::from_f64(6.172_838));
    assert_eq!(summary.count, 2);

    Ok(())
}
