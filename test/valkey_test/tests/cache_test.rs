use std::future::Ready;
use std::future::ready;
use std::time::Duration;

use framework::exception;
use framework::exception::Exception;
use framework_macro::Validate;
use framework_macro::e2e_test;
use framework_valkey::Cache;
use framework_valkey::Valkey;
use framework_valkey::ValkeyConfig;
use serde::Deserialize;
use serde::Serialize;
use tokio::time::sleep;
use valkey_test::client;

#[derive(Serialize, Deserialize, Validate, Debug, PartialEq)]
struct User {
    #[not_blank]
    name: String,
}

fn user(name: &str) -> User {
    User { name: name.to_owned() }
}

fn load(name: &str) -> Ready<Result<User, Exception>> {
    ready(Ok(user(name)))
}

fn fail() -> Ready<Result<User, Exception>> {
    ready(Err(exception!("failed to load")))
}

#[e2e_test]
async fn cache() -> Result<(), Exception> {
    let valkey = client();
    let cache = Cache::new("cache_test", Duration::from_millis(500));
    valkey.delete("cache_test:1").await?;

    // an error of the loader is returned, and not cached
    assert_eq!(cache.get(&valkey, "1", fail()).await.unwrap_err().message, "failed to load");
    assert_eq!(valkey.get("cache_test:1").await?, None);

    // the result of the loader is not used on a hit
    assert_eq!(cache.get(&valkey, "1", load("a")).await?, user("a"));
    assert_eq!(valkey.get("cache_test:1").await?.as_deref(), Some(r#"{"name":"a"}"#));
    assert_eq!(cache.get(&valkey, "1", fail()).await?, user("a"));

    sleep(Duration::from_millis(700)).await;
    assert_eq!(cache.get(&valkey, "1", load("b")).await?, user("b"));

    cache.put(&valkey, "1", &user("c")).await?;
    assert_eq!(cache.get(&valkey, "1", fail()).await?, user("c"));

    cache.evict(&valkey, "1").await;
    assert_eq!(cache.get(&valkey, "1", load("d")).await?, user("d"));

    // stale values are loaded again: not json, structure changed, validation failed
    for stale in ["{", r#"{"first_name":"a"}"#, r#"{"name":" "}"#] {
        valkey.set("cache_test:1", stale, None).await?;
        assert_eq!(cache.get(&valkey, "1", load("new")).await?, user("new"), "stale={stale}");
        assert_eq!(cache.get(&valkey, "1", fail()).await?, user("new"), "stale={stale}");
    }
    cache.evict(&valkey, "1").await;

    // valkey is down, nothing listens on port 1
    let valkey = Valkey::new(ValkeyConfig {
        url: "valkey://localhost:1".to_owned(),
        checkout_timeout: Duration::from_millis(100),
        ..ValkeyConfig::default()
    });
    assert_eq!(cache.get(&valkey, "1", load("a")).await?, user("a"));
    cache.put(&valkey, "1", &user("a")).await?;
    cache.evict(&valkey, "1").await;

    Ok(())
}
