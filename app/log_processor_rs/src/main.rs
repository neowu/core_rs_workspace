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
use framework::system::System;
use framework::time::Offset;
use framework::time::Time;
use framework_clickhouse::ClickHouse;
use framework_nats::Client;
use framework_nats::SystemNatsExt as _;
use framework_nats::appender::ACTION_SUBJECT;
use framework_nats::appender::METRICS_SUBJECT;
use framework_nats::consumer::BatchConsumer;
use framework_nats::consumer::BatchConsumerConfig;
use framework_nats::jetstream::StreamConfig;
use serde::Deserialize;

use crate::alert::AlertConfig;
use crate::alert::AlertService;
use crate::job::archive_to_gcs_job;
use crate::job::schedule_monitors;
use crate::monitor::Monitor;
use crate::monitor::MonitorConfig;
use crate::nats::action_handler::action_message_handler;
use crate::nats::metrics_handler::metrics_message_handler;
use crate::state::AppState;

mod alert;
mod job;
mod monitor;
mod nats;
mod state;

#[derive(Debug, Deserialize)]
struct AppConfig {
    nats_url: String,
    clickhouse: ClickhouseConfig,
}

#[derive(Debug, Deserialize)]
struct ClickhouseConfig {
    url: String,
    user: String,
    password: EnvString,
}

#[tokio::main]
async fn main() -> Result<(), Exception> {
    let config: AppConfig = load_config!("assets/conf.json");
    let alert_config: AlertConfig = load_config!("assets/alert.json");
    let monitor_config: MonitorConfig = load_config!("assets/monitor.json");

    let system = System::init(env!("CARGO_PKG_NAME"));

    // slack notification runs on the executor, out of the consumer path
    // the app must not log to nats itself, it consumes the same stream and would amplify its own actions
    let mut system = system.start_logger(ConsoleAppender);

    let clickhouse = &config.clickhouse;
    init_clickhouse(ClickHouse::new(&clickhouse.url, &clickhouse.user, &clickhouse.password, None)).await?;

    let client = Client::new(&config.nats_url);
    // after clickhouse, it deletes the consumers: a failure in between would leave none
    init_jetstream(client.clone()).await?;

    let state = Arc::new(AppState {
        clickhouse: ClickHouse::new(&clickhouse.url, &clickhouse.user, &clickhouse.password, Some("log")),
        alert_service: AlertService::new(alert_config),
        monitor: Monitor::new(monitor_config, system.start_nats_producer(client.clone())),
    });

    let mut scheduler = Scheduler::new(Offset::UTC);
    // 8:00am UTC leaves 8 hours for actions to finish: an action's timestamp is its start time,
    // which clickhouse partitions by
    scheduler.schedule_daily("archive_to_gcs_job", archive_to_gcs_job, Time::new(8, 0, 0));
    schedule_monitors(&state.monitor, &mut scheduler);
    system.start_scheduler(scheduler, Arc::clone(&state));

    // one batch per consumer becomes one clickhouse insert, so favor larger batches over latency
    // a lost batch of logs is fine, see spec 5.3
    let consumer_config =
        BatchConsumerConfig { batch_max_messages: 5_000, batch_max_wait: Duration::from_secs(3), ack: false };

    let action_consumer = BatchConsumer::new(
        client.clone(),
        "log",
        concat!(env!("CARGO_BIN_NAME"), "_action"),
        &ACTION_SUBJECT,
        action_message_handler,
        consumer_config,
    );
    system.start_nats_batch_consumer(action_consumer, Arc::clone(&state));

    let metrics_consumer = BatchConsumer::new(
        client,
        "log",
        concat!(env!("CARGO_BIN_NAME"), "_metrics"),
        &METRICS_SUBJECT,
        metrics_message_handler,
        consumer_config,
    );
    system.start_nats_batch_consumer(metrics_consumer, state);

    system.run().await;

    Ok(())
}

// the appender only publishes, the stream itself is owned here
async fn init_jetstream(client: Client) -> Result<(), Exception> {
    console!("init log jetstream");
    log::action("task", None, async {
        context!(task = "init_jetstream");

        let config = StreamConfig {
            name: "log",
            subjects: vec!["log.>"],
            max_age: Duration::from_hours(24 * 7),
            ..Default::default()
        };
        client.create_or_update_stream(&config).await?;

        // TODO: ack policy was all, now none, which can't be updated, so the consumers are recreated;
        // remove this once deployed everywhere, until then every start skips what is not consumed yet
        client.delete_consumer("log", concat!(env!("CARGO_BIN_NAME"), "_action")).await?;
        client.delete_consumer("log", concat!(env!("CARGO_BIN_NAME"), "_metrics")).await?;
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
        clickhouse.execute(&fs::read_to_string(asset_path!("assets/clickhouse/metrics.sql"))?, &[]).await?;

        Ok(())
    })
    .await
}
