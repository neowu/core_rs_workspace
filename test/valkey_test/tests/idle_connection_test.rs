use std::time::Duration;

use framework::exception::Exception;
use framework_macro::e2e_test;
use framework_valkey::Valkey;
use framework_valkey::ValkeyConfig;
use tokio::time::sleep;

#[e2e_test]
async fn idle_connection() -> Result<(), Exception> {
    let valkey = Valkey::new(ValkeyConfig {
        url: "valkey://valkey.test:6379".to_owned(),
        pool_max_size: 1,
        ..ValkeyConfig::default()
    });
    valkey.set("idle_connection_test:value", b"hello", None).await?;

    // the server closes a connection idle for 1s, the pool drops it at checkout and connects again
    sleep(Duration::from_secs(3)).await;
    assert_eq!(valkey.get("idle_connection_test:value").await?, Some(b"hello".to_vec()));
    assert!(valkey.delete("idle_connection_test:value").await?);

    Ok(())
}
