use std::time::Duration;

use framework::exception::Exception;
use framework_macro::e2e_test;
use framework_valkey::Valkey;
use framework_valkey::ValkeyConfig;
use framework_valkey::error_code;

#[e2e_test]
async fn error() -> Result<(), Exception> {
    // nothing listens on port 1, connect is retried until the checkout timeout
    let valkey = Valkey::new(ValkeyConfig {
        url: "valkey://valkey.test:1".to_owned(),
        checkout_timeout: Duration::from_millis(100),
        pool_max_size: 1,
        ..ValkeyConfig::default()
    });
    let error = valkey.get("error_test:value").await.unwrap_err();
    assert_eq!(error.code, Some(error_code::VALKEY_ERROR));
    assert_eq!(error.message, "failed to get valkey connection, url=valkey://valkey.test:1");

    // an error reply fails the command, the single connection is reused
    let valkey = Valkey::new(ValkeyConfig {
        url: "valkey://valkey.test:6379".to_owned(),
        pool_max_size: 1,
        ..ValkeyConfig::default()
    });
    valkey.set("error_test:value", "text", None).await?;
    let error = valkey.increase("error_test:value", 1).await.unwrap_err();
    assert_eq!(error.code, Some(error_code::VALKEY_ERROR));
    assert_eq!(
        error.message,
        "failed to call valkey, url=valkey://valkey.test:6379, error=ERR value is not an integer or out of range"
    );
    assert_eq!(valkey.get("error_test:value").await?.as_deref(), Some("text"));
    assert!(valkey.delete("error_test:value").await?);

    Ok(())
}
