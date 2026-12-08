use std::fs;
use std::sync::Arc;
use std::time::Duration;

use framework::appender::ConsoleAppender;
use framework::asset_path;
use framework::config::EnvString;
use framework::console;
use framework::context;
use framework::exception::Exception;
use framework::load_config;
use framework::log;
use framework::schedule::Scheduler;
use framework::system::DefaultEnv;
use framework::system::System;
use framework::task::start_executor;
use framework::time::Offset;
use framework::time::Time;
use framework::web::diagnostic;
use framework::web::router::Router;
use framework::web::server::HttpServer;
use framework::web::server::HttpServerConfig;
use framework_clickhouse::ClickHouse;
use framework_kafka::Topic;
use framework_kafka::consumer::ConsumerConfig;
use framework_kafka::consumer::MessageConsumer;
use serde::Deserialize;

use crate::job::archive_to_gcs_job;
use crate::kafka::action_log_handler::action_log_message_handler;
use crate::kafka::event_handler::event_message_handler;
use crate::kafka::stat_handler::stat_message_handler;

mod job;
mod kafka;

#[derive(Debug, Deserialize)]
struct AppConfig {
    kafka_uri: String,
    clickhouse: ClickhouseConfig,
}

#[derive(Debug, Deserialize)]
struct ClickhouseConfig {
    uri: String,
    user: String,
    password: EnvString,
}

pub(crate) struct AppState {
    clickhouse: ClickHouse,
}

#[tokio::main]
async fn main() -> Result<(), Exception> {
    let config: AppConfig = load_config!("assets/conf.json");

    let mut system = System::init(env!("CARGO_PKG_NAME"), DefaultEnv).await;

    let executor = start_executor();
    system.add_metrics(executor.metrics());

    let mut consumer = MessageConsumer::new(
        config.kafka_uri,
        env!("CARGO_BIN_NAME"),
        &ConsumerConfig { poll_max_wait_time: Duration::from_secs(3), poll_max_records: 5_000, ..Default::default() },
    );
    consumer.add_bulk_handler(&Topic::new("action-log-v2"), action_log_message_handler);
    consumer.add_bulk_handler(&Topic::new("stat"), stat_message_handler);
    consumer.add_bulk_handler(&Topic::new("event-v2"), event_message_handler);
    system.add_metrics(consumer.metrics());

    let system = system.start_logger(ConsoleAppender);

    let mut scheduler = Scheduler::new(Offset::UTC);
    // 8:00am UTC leaves 8 hours for actions to finish: an action's timestamp is its start time,
    // which clickhouse partitions by
    scheduler.schedule_daily("archive_to_gcs_job", archive_to_gcs_job, Time::new(8, 0, 0));

    let clickhouse = &config.clickhouse;
    init_clickhouse(ClickHouse::new(&clickhouse.uri, &clickhouse.user, &clickhouse.password, None)).await?;

    let state = Arc::new(AppState {
        clickhouse: ClickHouse::new(&clickhouse.uri, &clickhouse.user, &clickhouse.password, Some("log")),
    });

    let sys_routes = Router::new().merge(scheduler.routes(Arc::clone(&state))).merge(diagnostic::routes());

    let scheduler_state = Arc::clone(&state);
    system.start_service(|token| scheduler.start(scheduler_state, token));

    system.start_service(|token| consumer.start(state, token));

    system.start_service(|token| {
        HttpServer::new(HttpServerConfig { bind_address: "127.0.0.1:8081".to_owned(), ..Default::default() })
            .start(sys_routes, token)
    });

    system.wait().await;
    executor.shutdown(Duration::from_secs(15)).await;
    system.shutdown_logger().await;

    Ok(())
}

async fn init_clickhouse(clickhouse: ClickHouse) -> Result<(), Exception> {
    console!("init clickhouse");

    log::action("task", None, async {
        context!(task = "init_clickhouse");

        clickhouse.execute("CREATE DATABASE IF NOT EXISTS log", &[]).await?;
        clickhouse.execute(&fs::read_to_string(asset_path!("assets/clickhouse/action.sql"))?, &[]).await?;
        clickhouse.execute(&fs::read_to_string(asset_path!("assets/clickhouse/trace.sql"))?, &[]).await?;
        clickhouse.execute(&fs::read_to_string(asset_path!("assets/clickhouse/event.sql"))?, &[]).await?;
        clickhouse.execute(&fs::read_to_string(asset_path!("assets/clickhouse/stat.sql"))?, &[]).await?;

        Ok(())
    })
    .await
}
