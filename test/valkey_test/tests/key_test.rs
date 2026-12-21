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

    valkey.set("key_test:value", b"hello", None).await?;
    assert_eq!(valkey.get("key_test:value").await?, Some(b"hello".to_vec()));

    // binary safe, CRLF and NUL are data
    valkey.set("key_test:value", b"\r\n\0\xff", None).await?;
    assert_eq!(valkey.get("key_test:value").await?, Some(b"\r\n\0\xff".to_vec()));

    valkey.set("key_test:value", b"", None).await?;
    assert_eq!(valkey.get("key_test:value").await?, Some(vec![]));

    // larger than one socket read
    let large = vec![b'x'; 1024 * 1024];
    valkey.set("key_test:value", &large, None).await?;
    assert_eq!(valkey.get("key_test:value").await?, Some(large));

    assert!(!valkey.set_if_absent("key_test:value", b"other", None).await?);
    assert!(valkey.delete("key_test:value").await?);
    assert!(!valkey.delete("key_test:value").await?);
    assert!(valkey.set_if_absent("key_test:value", b"other", Some(Duration::from_millis(100))).await?);
    assert_eq!(valkey.get("key_test:value").await?, Some(b"other".to_vec()));

    sleep(Duration::from_millis(200)).await;
    assert_eq!(valkey.get("key_test:value").await?, None);

    valkey.set("key_test:value", b"expired", Some(Duration::from_millis(100))).await?;
    sleep(Duration::from_millis(200)).await;
    assert_eq!(valkey.get("key_test:value").await?, None);

    assert_eq!(valkey.increase("key_test:counter", 1).await?, 1);
    assert_eq!(valkey.increase("key_test:counter", 5).await?, 6);
    assert_eq!(valkey.increase("key_test:counter", -10).await?, -4);
    assert_eq!(valkey.get("key_test:counter").await?, Some(b"-4".to_vec()));

    Ok(())
}
