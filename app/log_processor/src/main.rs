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
use framework::spawn_action;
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

use crate::elasticsearch::Elasticsearch;
use crate::job::archive_to_gcs_job;
use crate::job::cleanup_old_index_job;
use crate::kafka::action_log_handler::action_log_message_handler;
use crate::kafka::event_handler::event_message_handler;
use crate::kafka::stat_handler::stat_message_handler;

mod elasticsearch;
mod job;
mod kafka;
mod kibana;

#[derive(Debug, Deserialize)]
struct AppConfig {
    kafka_uri: String,
    elasticsearch_uri: String,
    kibana_uri: String,
    banner: String,
    clickhouse: Option<ClickhouseConfig>,
}

#[derive(Debug, Deserialize)]
struct ClickhouseConfig {
    uri: String,
    user: String,
    password: EnvString,
}

pub(crate) struct AppState {
    elasticsearch: Elasticsearch,
    clickhouse: Option<ClickHouse>,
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

    let kibana_uri = config.kibana_uri;
    let banner = config.banner;

    // kibana init is fallible
    spawn_action!("import_kibana_objects", async move {
        let objects = fs::read_to_string(asset_path!("assets/kibana_objects.json"))?;
        let objects = objects.replace("${NOTIFICATION_BANNER}", &banner);
        kibana::import(&kibana_uri, objects).await?;
        console!("kibana objects are imported");
        Ok(())
    });

    let state = Arc::new(AppState {
        elasticsearch: Elasticsearch::new(config.elasticsearch_uri),
        clickhouse: config
            .clickhouse
            .as_ref()
            .map(|config| ClickHouse::new(&config.uri, &config.user, &config.password, Some("log"))),
    });

    init_elasticsearch(&state.elasticsearch).await?;

    let mut scheduler = Scheduler::new(Offset::UTC);
    scheduler.schedule_daily("cleanup_old_index_job", cleanup_old_index_job, Time::new(1, 0, 0));
    if let Some(config) = &config.clickhouse {
        let clickhouse = ClickHouse::new(&config.uri, &config.user, &config.password, None);
        init_clickhouse(clickhouse).await?;

        // 8:00am UTC leaves 8 hours for actions to finish: an action's timestamp is its start time,
        // which clickhouse partitions by
        scheduler.schedule_daily("archive_to_gcs_job", archive_to_gcs_job, Time::new(8, 0, 0));
    }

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

async fn init_elasticsearch(elasticsearch: &Elasticsearch) -> Result<(), Exception> {
    console!("init elasticsearch");

    log::action("task", None, async {
        context!(task = "init_elasticsearch");
        elasticsearch
            .put_index_template("action", fs::read_to_string(asset_path!("assets/index/action-index-template.json"))?)
            .await?;
        elasticsearch
            .put_index_template("event", fs::read_to_string(asset_path!("assets/index/event-index-template.json"))?)
            .await?;
        elasticsearch
            .put_index_template("stat", fs::read_to_string(asset_path!("assets/index/stat-index-template.json"))?)
            .await?;
        elasticsearch
            .put_index_template("trace", fs::read_to_string(asset_path!("assets/index/trace-index-template.json"))?)
            .await?;
        Ok(())
    })
    .await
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
