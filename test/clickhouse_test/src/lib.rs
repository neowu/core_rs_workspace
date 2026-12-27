use framework_clickhouse::ClickHouse;

pub fn client() -> ClickHouse {
    ClickHouse::new("http://clickhouse.test:8123", "root", "root", None)
}
