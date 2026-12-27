use std::time::Duration;

use framework::exception::Exception;
use framework_macro::e2e_test;
use tokio::time::sleep;
use valkey_test::client;

#[e2e_test]
async fn key() -> Result<(), Exception> {
    let valkey = client();
    valkey.delete("key_test:value").await?;
    valkey.delete("key_test:counter").await?;

    assert_eq!(valkey.get("key_test:value").await?, None);

    valkey.set("key_test:value", "hello", None).await?;
    assert_eq!(valkey.get("key_test:value").await?.as_deref(), Some("hello"));

    // CRLF and NUL are data, the length is in bytes
    valkey.set("key_test:value", "\r\n\0界", None).await?;
    assert_eq!(valkey.get("key_test:value").await?.as_deref(), Some("\r\n\0界"));

    valkey.set("key_test:value", "", None).await?;
    assert_eq!(valkey.get("key_test:value").await?.as_deref(), Some(""));

    // larger than one socket read
    let large = "x".repeat(1024 * 1024);
    valkey.set("key_test:value", &large, None).await?;
    assert_eq!(valkey.get("key_test:value").await?.as_deref(), Some(large.as_str()));

    assert!(!valkey.set_if_absent("key_test:value", "other", None).await?);
    assert!(valkey.delete("key_test:value").await?);
    assert!(!valkey.delete("key_test:value").await?);
    assert!(valkey.set_if_absent("key_test:value", "other", Some(Duration::from_millis(100))).await?);
    assert_eq!(valkey.get("key_test:value").await?.as_deref(), Some("other"));

    sleep(Duration::from_millis(200)).await;
    assert_eq!(valkey.get("key_test:value").await?, None);

    valkey.set("key_test:value", "expired", Some(Duration::from_millis(100))).await?;
    sleep(Duration::from_millis(200)).await;
    assert_eq!(valkey.get("key_test:value").await?, None);

    assert_eq!(valkey.increase("key_test:counter", 1).await?, 1);
    assert_eq!(valkey.increase("key_test:counter", 5).await?, 6);
    assert_eq!(valkey.increase("key_test:counter", -10).await?, -4);
    assert_eq!(valkey.get("key_test:counter").await?.as_deref(), Some("-4"));

    Ok(())
}
