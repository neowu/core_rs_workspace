#![allow(unused_crate_dependencies)]
use std::time::Duration;

use framework::appender::ConsoleAppender;
use framework::console;
use framework::spawn_action;
use framework::system::DefaultEnv;
use framework::system::System;
use tokio::time;

#[tokio::main]
async fn main() {
    let system = System::init(env!("CARGO_PKG_NAME"), DefaultEnv).await;

    let system = system.start_logger(ConsoleAppender);

    for i in 0..10 {
        spawn_action!("sleep", async move {
            time::sleep(Duration::from_secs(20)).await;
            console!("{i}");
            Ok(())
        });
    }

    system.run().await;
}
