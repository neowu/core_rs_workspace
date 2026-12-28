use clickhouse_test::client;
use framework::exception::Exception;
use framework::time::Date;
use framework::time::DateTime;
use framework_clickhouse::ClickHouse;
use framework_macro::ClickHouseRow;
use framework_macro::e2e_test;

#[derive(ClickHouseRow, Debug, Clone, PartialEq)]
#[table(name = "date_entity")]
struct DateEntity {
    #[column(name = "id")]
    id: String,
    #[column(name = "date")]
    date: Date,
    #[column(name = "time")]
    time: DateTime,
    #[column(name = "local_time")]
    local_time: DateTime,
}

// the columns as the server renders them
#[derive(ClickHouseRow)]
struct DateText {
    #[column(name = "date")]
    date: String,
    #[column(name = "time")]
    time: String,
    #[column(name = "local_time")]
    local_time: String,
}

async fn setup_schema(clickhouse: &ClickHouse) -> Result<(), Exception> {
    clickhouse.execute("DROP TABLE IF EXISTS date_entity", &[]).await?;
    clickhouse
        .execute(
            "CREATE TABLE IF NOT EXISTS date_entity (
                    id          String,
                    date        Date,
                    time        DateTime64(3, 'UTC'),
                    local_time  DateTime64(3, 'Asia/Hong_Kong')
                ) ENGINE = MergeTree ORDER BY (id)",
            &[],
        )
        .await?;
    Ok(())
}

#[e2e_test]
async fn date() -> Result<(), Exception> {
    let clickhouse = client();

    setup_schema(&clickhouse).await?;

    let time = DateTime::parse("2026-07-16T08:30:45.123Z")?;
    let entities = [
        DateEntity { id: "1".to_owned(), date: time.date(), time, local_time: time },
        // 2149-06-06 is the last day the u16 days of Date can address
        DateEntity { id: "2".to_owned(), date: Date::new(2149, 6, 6), time, local_time: time },
    ];
    clickhouse.insert(&entities).await?;

    let entity =
        clickhouse.select_one::<DateEntity>("SELECT ?fields FROM date_entity WHERE id = ?", &[&"1"]).await?.unwrap();
    assert_eq!(entity, entities[0]);

    // params are written as text; as bare numbers the server rejects a Date and silently fails to match
    // a DateTime64
    let entity = clickhouse
        .select_one::<DateEntity>(
            "SELECT ?fields FROM date_entity WHERE date = ? AND time = ? AND local_time = ?",
            &[&entities[0].date, &time, &time],
        )
        .await?
        .unwrap();
    assert_eq!(entity, entities[0]);

    // toString() renders what the server sees, so a wrong scale / timezone
    // fails here even though the symmetric round trip above would still pass
    let text = clickhouse
        .select_one::<DateText>(
            "SELECT toString(date) AS date, toString(time) AS time, toString(local_time) AS local_time FROM date_entity WHERE id = ?",
            &[&"1"],
        )
        .await?
        .unwrap();
    assert_eq!(text.time, "2026-07-16 08:30:45.123");
    assert_eq!(text.date, "2026-07-16");
    // same instant rendered in the column timezone, Asia/Hong_Kong (UTC+8)
    assert_eq!(text.local_time, "2026-07-16 16:30:45.123");

    // the upper bound row round trips through the u16 days of Date
    let entity =
        clickhouse.select_one::<DateEntity>("SELECT ?fields FROM date_entity WHERE id = ?", &[&"2"]).await?.unwrap();
    assert_eq!(entity, entities[1]);

    let date =
        clickhouse.select_one::<String>("SELECT toString(date) FROM date_entity WHERE id = ?", &[&"2"]).await?.unwrap();
    assert_eq!(date, "2149-06-06");

    // the server clamps a date outside the Date range instead of failing, so writing the row rejects it first
    let out_of_range = DateEntity { id: "3".to_owned(), date: Date::new(2149, 6, 7), ..entities[1] };
    let error = clickhouse.insert(&[out_of_range]).await.unwrap_err();
    assert!(error.to_string().contains("date is out of range, date=2149-06-07"));

    let before_epoch = DateEntity { id: "4".to_owned(), date: Date::new(1969, 12, 31), ..entities[1] };
    let error = clickhouse.insert(&[before_epoch]).await.unwrap_err();
    assert!(error.to_string().contains("date is out of range, date=1969-12-31"));

    Ok(())
}
