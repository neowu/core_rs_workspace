use clickhouse_test::client;
use framework::exception::Exception;
use framework_clickhouse::ClickHouse;
use framework_clickhouse::types::Decimal64;
use framework_macro::e2e_test;
use serde::Deserialize;
use serde::Serialize;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
struct DecimalEntity {
    id: String,
    decimal: Decimal64<6>,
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
    clickhouse.insert("decimal_entity", &entities).await?;

    let entity = clickhouse
        .select_one::<DecimalEntity>("SELECT ?fields FROM decimal_entity WHERE id = ?", &[&"1"])
        .await?
        .unwrap();
    assert_eq!(entity, entities[0]);
    assert_eq!(entity.decimal.to_f64(), entities[0].decimal.to_f64());

    // toString() renders what the server sees, so a wrong scale fails here
    // even though the symmetric serde round trip above would still pass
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
    let (sum, avg, count) = clickhouse
        .select_one::<(Decimal64<6>, Decimal64<6>, i64)>(
            "SELECT toDecimal64(sum(decimal), 6), toDecimal64(avg(decimal), 6), count() FROM decimal_entity",
            &[],
        )
        .await?
        .unwrap();
    assert_eq!(sum, Decimal64::from_f64(12.345_677));
    assert_eq!(avg, Decimal64::from_f64(6.172_838));
    assert_eq!(count, 2);

    Ok(())
}
