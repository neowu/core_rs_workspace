use std::sync::mpsc;
use std::time::Duration;

use framework::exception::Exception;
use framework::spawn_action;
use framework::task::block_in_place;
use framework::task::start_executor;
use framework_macro::integration_test;
use tokio::time::sleep;

// the closure blocks its worker thread, the runtime keeps serving other tasks meanwhile:
// it waits on a value only a spawned action can produce
#[integration_test]
async fn block_in_place_keeps_runtime_serving() -> Result<(), Exception> {
    let executor = start_executor();

    let (sender, receiver) = mpsc::channel();
    spawn_action!("produce", async move {
        sleep(Duration::from_millis(10)).await;
        sender.send(21).unwrap();
        Ok(())
    });

    let result = block_in_place(|| receiver.recv_timeout(Duration::from_secs(5)).map(|value| value * 2));
    assert_eq!(result, Ok(42));

    executor.shutdown(Duration::from_secs(5)).await;
    Ok(())
}
