use framework::exception::Exception;
use framework_macro::e2e_test;
use framework_valkey::Valkey;
use framework_valkey::ValkeyConfig;
use framework_valkey::error_code;

fn client(password: &str) -> Valkey {
    Valkey::new(ValkeyConfig {
        url: "valkey://valkey.test:6379".to_owned(),
        user: "tester".to_owned(),
        password: password.to_owned(),
        client: env!("CARGO_PKG_NAME"),
        ..ValkeyConfig::default()
    })
}

#[e2e_test]
async fn auth() -> Result<(), Exception> {
    let valkey = client("secret");
    valkey.set("auth_test:value", b"hello", None).await?;
    assert_eq!(valkey.get("auth_test:value").await?, Some(b"hello".to_vec()));
    assert!(valkey.delete("auth_test:value").await?);

    let error = client("wrong").get("auth_test:value").await.unwrap_err();
    assert_eq!(error.code, Some(error_code::VALKEY_ERROR));
    assert_eq!(error.message, "failed to get valkey connection, url=valkey://valkey.test:6379");
    assert_eq!(
        error.source.unwrap().message,
        "failed to call valkey, url=valkey://valkey.test:6379, error=WRONGPASS invalid username-password pair or user \
         is disabled."
    );

    Ok(())
}
