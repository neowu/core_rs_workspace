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
use framework::time::Offset;
use framework::time::Time;
use framework_clickhouse::ClickHouse;
use framework_kafka::SystemKafkaExt as _;
use framework_kafka::Topic;
use framework_kafka::consumer::ConsumerConfig;
use framework_kafka::consumer::MessageConsumer;
use log_interface::EVENT_TOPIC;
use serde::Deserialize;

use crate::alert::AlertConfig;
use crate::alert::AlertService;
use crate::job::archive_to_gcs_job;
use crate::kafka::action_log_handler::action_log_message_handler;
use crate::kafka::event_handler::event_message_handler;
use crate::kafka::stat_handler::STAT_TOPIC;
use crate::kafka::stat_handler::stat_message_handler;
use crate::monitor::Monitor;
use crate::monitor::MonitorConfig;

mod alert;
mod job;
mod kafka;
mod monitor;

#[derive(Debug, Deserialize)]
struct AppConfig {
    kafka_servers: String,
    clickhouse: ClickhouseConfig,
}

#[derive(Debug, Deserialize)]
struct ClickhouseConfig {
    url: String,
    user: String,
    password: EnvString,
}

pub(crate) struct AppState {
    clickhouse: ClickHouse,
    alert_service: AlertService,
    monitor: Monitor,
}

#[tokio::main]
async fn main() -> Result<(), Exception> {
    let config: AppConfig = load_config!("assets/conf.json");
    let alert_config: AlertConfig = load_config!("assets/alert.json");
    let monitor_config: MonitorConfig = load_config!("assets/monitor.json");

    let system = System::init(env!("CARGO_PKG_NAME"), DefaultEnv).await;
    let mut system = system.start_logger(ConsoleAppender);

    let clickhouse = &config.clickhouse;
    init_clickhouse(ClickHouse::new(&clickhouse.url, &clickhouse.user, &clickhouse.password, None)).await?;

    let state = Arc::new(AppState {
        clickhouse: ClickHouse::new(&clickhouse.url, &clickhouse.user, &clickhouse.password, Some("log")),
        alert_service: AlertService::new(alert_config),
        monitor: Monitor::new(monitor_config, config.kafka_servers.clone()),
    });

    let mut scheduler = Scheduler::new(Offset::UTC);
    // 8:00am UTC leaves 8 hours for actions to finish: an action's timestamp is its start time,
    // which clickhouse partitions by
    scheduler.schedule_daily("archive_to_gcs_job", archive_to_gcs_job, Time::new(8, 0, 0));
    state.monitor.schedule(&mut scheduler);
    system.start_scheduler(scheduler, Arc::clone(&state));

    let mut consumer = MessageConsumer::new(
        config.kafka_servers,
        env!("CARGO_PKG_NAME"),
        &ConsumerConfig { poll_max_wait_time: Duration::from_secs(3), poll_max_records: 5_000, ..Default::default() },
    );
    consumer.add_bulk_handler(&Topic::new("action-log-v2"), action_log_message_handler);
    consumer.add_bulk_handler(&STAT_TOPIC, stat_message_handler);
    consumer.add_bulk_handler(&EVENT_TOPIC, event_message_handler);
    system.start_kafka_consumer(consumer, state);

    system.run().await;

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
