use std::sync::Arc;
use std::time::Duration;

use framework::appender::ConsoleAppender;
use framework::config::EnvString;
use framework::load_config;
use framework::schedule::Scheduler;
use framework::system::DefaultEnv;
use framework::system::System;
use framework::time::Offset;
use framework::time::SignedDuration;
use framework::web::router::Router;
use framework::web::server::HttpServer;
use framework::web::server::HttpServerConfig;
use framework_postgres::Database;
use framework_postgres::DbConfig;
use serde::Deserialize;

use crate::job::demo_job;

mod job;
mod operation;
pub mod user;
mod web;

pub(crate) struct AppState {
    db: Database,
}

#[allow(unused)]
#[derive(Debug, Deserialize)]
// lint: expect(unused_pub) used by examples
pub struct AppConfig {
    nats_appender_url: String,
    pub db_url: String,
    pub db_user: String,
    pub db_password: EnvString,
}

#[inline]
pub async fn run() {
    let config: AppConfig = load_config!("assets/conf.json");

    let system = System::init(env!("CARGO_PKG_NAME"), DefaultEnv).await;
    // let system = system.start_logger(NatsAppender::new(&config.nats_appender_url).await);
    let mut system = system.start_logger(ConsoleAppender);

    let db = Database::new(DbConfig {
        uri: config.db_url,
        user: config.db_user,
        password: config.db_password.into(),
        client: env!("CARGO_PKG_NAME"),
        ..DbConfig::default()
    });
    system.add_metrics(db.metrics());

    let state = Arc::new(AppState { db });

    system.add_sys_routes(operation::routes());

    let mut scheduler = Scheduler::new(Offset::new(8, 0));
    scheduler.schedule_fixed_rate("demo", demo_job, SignedDuration::from_hours(1));
    system.start_scheduler(scheduler, Arc::clone(&state));

    let app = Router::new().merge(user::web::routes(state)).merge(web::routes());
    let http_server = HttpServer::new(HttpServerConfig { shutdown_delay: Duration::ZERO, ..Default::default() });
    system.start_http_server(http_server, app);

    system.run().await;
}
