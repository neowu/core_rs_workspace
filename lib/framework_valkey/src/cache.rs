use std::marker::PhantomData;
use std::time::Duration;

use framework::exception;
use framework::exception::Exception;
use framework::log;
use framework::stats;
use framework::validate::Validator;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::client::Valkey;
use crate::error_code::CACHE_STORE_FAILED;
use crate::error_code::INVALID_CACHE_DATA;

// a failure of valkey is logged as warning and never fails the caller
// lint: expect(unused_pub) api for other workspaces
pub struct Cache<T> {
    name: &'static str,
    expiration: Duration,
    _marker: PhantomData<fn() -> T>,
}

impl<T> Cache<T>
where
    T: Serialize + DeserializeOwned + Validator,
{
    // lint: expect(unused_pub) api for other workspaces
    pub const fn new(name: &'static str, expiration: Duration) -> Cache<T> {
        Cache { name, expiration, _marker: PhantomData }
    }

    // loader only runs if the value is missing or stale, its error is returned and nothing is cached
    // lint: expect(unused_pub) api for other workspaces
    pub async fn get(
        &self,
        valkey: &Valkey,
        key: &str,
        loader: impl Future<Output = Result<T, Exception>>,
    ) -> Result<T, Exception> {
        let cache_key = self.cache_key(key);
        let cached = match valkey.get(&cache_key).await {
            Ok(cached) => cached,
            Err(err) => {
                log!(
                    exception = exception!(
                        severity = Warn,
                        code = CACHE_STORE_FAILED,
                        source = err,
                        "failed to read cache, key={cache_key}"
                    )
                );
                stats!(cache_misses = 1);
                // not put back, it would likely wait for the same timeout again
                return loader.await;
            }
        };
        if let Some(json) = cached {
            match decode(&json) {
                Ok(value) => {
                    stats!(cache_hits = 1);
                    return Ok(value);
                }
                Err(err) => {
                    log!(
                        exception = exception!(
                            severity = Warn,
                            code = INVALID_CACHE_DATA,
                            source = err,
                            "invalid value from cache, will reload, key={cache_key}"
                        )
                    );
                }
            }
        }

        stats!(cache_misses = 1);
        let value = loader.await?;
        let json = encode(&cache_key, &value)?;
        self.store(valkey, &cache_key, &json).await;
        Ok(value)
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn put(&self, valkey: &Valkey, key: &str, value: &T) -> Result<(), Exception> {
        let cache_key = self.cache_key(key);
        let json = encode(&cache_key, value)?;
        self.store(valkey, &cache_key, &json).await;
        Ok(())
    }

    // lint: expect(unused_pub) api for other workspaces
    pub async fn evict(&self, valkey: &Valkey, key: &str) {
        let cache_key = self.cache_key(key);
        if let Err(err) = valkey.delete(&cache_key).await {
            log!(
                exception = exception!(
                    severity = Warn,
                    code = CACHE_STORE_FAILED,
                    source = err,
                    "failed to evict cache, key={cache_key}"
                )
            );
        }
    }

    async fn store(&self, valkey: &Valkey, cache_key: &str, json: &str) {
        if let Err(err) = valkey.set(cache_key, json, Some(self.expiration)).await {
            log!(
                exception = exception!(
                    severity = Warn,
                    code = CACHE_STORE_FAILED,
                    source = err,
                    "failed to write cache, key={cache_key}"
                )
            );
        }
    }

    fn cache_key(&self, key: &str) -> String {
        format!("{}:{key}", self.name)
    }
}

// serde_json is called directly, the errors of framework::json carry the value, which is never logged
fn encode<T: Serialize>(cache_key: &str, value: &T) -> Result<String, Exception> {
    serde_json::to_string(value)
        .map_err(|err| exception!(source = err, "failed to serialize cache value, key={cache_key}"))
}

// a value can be stale, e.g. it was cached before the type or its validation changed
fn decode<T: DeserializeOwned + Validator>(json: &str) -> Result<T, Exception> {
    let value: T = serde_json::from_str(json)?;
    value.validate()?;
    Ok(value)
}
