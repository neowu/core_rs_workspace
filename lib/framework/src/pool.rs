use std::collections::VecDeque;
use std::ops::Deref;
use std::ops::DerefMut;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::time;

use crate::exception;
use crate::exception::Exception;
use crate::metrics::Counter;
use crate::metrics::CounterGuard;
use crate::warn;

mod error_code {
    use crate::exception::ErrorCode;

    pub(super) const POOL_INVALID_RESOURCE: ErrorCode = ErrorCode::new("POOL_INVALID_RESOURCE");
}

pub trait ResourceManager {
    type Target: Sized;

    fn create(&self) -> impl Future<Output = Result<Self::Target, Exception>> + Send;
    fn is_valid(item: &Self::Target) -> impl Future<Output = bool> + Send;
    fn is_closed(item: &Self::Target) -> bool;
}

struct Resource<T> {
    item: T,
    created_time: Instant,
    return_time: Instant,
}

pub struct ResourcePool<R>
where
    R: ResourceManager,
{
    storage: Mutex<VecDeque<Resource<R::Target>>>,
    semaphore: Arc<Semaphore>,
    counter: Counter,
    manager: R,
    max_valid_window: Duration,
    max_life_time: Duration,
    max_idle_time: Duration,
    checkout_timeout: Duration,
}

impl<R> ResourcePool<R>
where
    R: ResourceManager,
{
    pub fn new(
        manager: R,
        capacity: usize,
        max_valid_window: Duration,
        max_life_time: Duration,
        max_idle_time: Duration,
        checkout_timeout: Duration,
    ) -> ResourcePool<R> {
        ResourcePool {
            storage: Mutex::new(VecDeque::with_capacity(capacity)),
            semaphore: Arc::new(Semaphore::new(capacity)),
            counter: Counter::default(),
            manager,
            max_valid_window,
            max_life_time,
            max_idle_time,
            checkout_timeout,
        }
    }

    // the timeout covers the whole checkout, a stalled create or validation must not hold the permit forever
    pub async fn checkout(&'_ self) -> Result<ResourceGuard<'_, R>, Exception> {
        match time::timeout(self.checkout_timeout, self.acquire()).await {
            Ok(result) => result,
            Err(_) => Err(exception!("timeout")),
        }
    }

    async fn acquire(&'_ self) -> Result<ResourceGuard<'_, R>, Exception> {
        let Ok(permit) = Arc::clone(&self.semaphore).acquire_owned().await else {
            return Err(exception!("pool is closed"));
        };
        let counter = self.counter.increase();

        let resource = loop {
            // most recently returned first, so the cold ones idle out at the front
            let candidate = {
                let mut storage = self.storage.lock().unwrap();
                storage.pop_back()
            };

            match candidate {
                None => {
                    let item = self.manager.create().await?;
                    let now = Instant::now();
                    break Resource { item, created_time: now, return_time: now };
                }
                Some(res) => {
                    if res.created_time.elapsed() >= self.max_life_time {
                        continue;
                    }
                    // within the window skip is_valid, unless it was closed while idle (by server or network)
                    if res.return_time.elapsed() < self.max_valid_window && !R::is_closed(&res.item) {
                        break res;
                    }

                    let is_valid = R::is_valid(&res.item).await;
                    if is_valid {
                        break res;
                    }
                    warn!(error_code = error_code::POOL_INVALID_RESOURCE, "resource is not valid, try next");
                }
            }
        };

        Ok(ResourceGuard { resource: Some(resource), pool: self, _permit: permit, _counter: counter })
    }

    // storage is ordered by return time, resources idle too long are at the front
    fn evict_idle(&self) {
        loop {
            let evicted = {
                let mut storage = self.storage.lock().unwrap();
                storage.pop_front_if(|resource| resource.return_time.elapsed() >= self.max_idle_time)
            };
            if evicted.is_none() {
                break;
            }
        }
    }

    pub fn active_count(&self) -> u32 {
        self.counter.max()
    }
}

pub struct ResourceGuard<'a, R>
where
    R: ResourceManager,
{
    resource: Option<Resource<R::Target>>,
    pool: &'a ResourcePool<R>,
    _permit: OwnedSemaphorePermit,
    _counter: CounterGuard<'a>,
}

impl<R> Deref for ResourceGuard<'_, R>
where
    R: ResourceManager,
{
    type Target = R::Target;

    fn deref(&self) -> &Self::Target {
        &self.resource.as_ref().expect("ResourceGuard always holds a resource").item
    }
}

impl<R> DerefMut for ResourceGuard<'_, R>
where
    R: ResourceManager,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.resource.as_mut().expect("ResourceGuard always holds a resource").item
    }
}

impl<R> Drop for ResourceGuard<'_, R>
where
    R: ResourceManager,
{
    fn drop(&mut self) {
        if let Some(mut resource) = self.resource.take()
            && !R::is_closed(&resource.item)
            && resource.created_time.elapsed() < self.pool.max_life_time
        {
            resource.return_time = Instant::now();
            let mut storage = self.pool.storage.lock().unwrap();
            storage.push_back(resource);
        }
        self.pool.evict_idle();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU32;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use tokio::time;

    use super::ResourceManager;
    use super::ResourcePool;
    use crate::exception::Exception;

    #[derive(Default)]
    struct TestManager {
        next_id: AtomicU32,
    }

    impl ResourceManager for TestManager {
        type Target = u32;

        async fn create(&self) -> Result<u32, Exception> {
            Ok(self.next_id.fetch_add(1, Ordering::Relaxed))
        }

        async fn is_valid(_item: &u32) -> bool {
            true
        }

        fn is_closed(_item: &u32) -> bool {
            false
        }
    }

    fn pool(max_idle_time: Duration) -> ResourcePool<TestManager> {
        ResourcePool::new(
            TestManager::default(),
            4,
            Duration::from_secs(30),
            Duration::from_hours(1),
            max_idle_time,
            Duration::from_secs(5),
        )
    }

    fn idle_count(pool: &ResourcePool<TestManager>) -> usize {
        pool.storage.lock().unwrap().len()
    }

    #[tokio::test]
    async fn checkout_reuses_most_recently_returned() {
        let pool = pool(Duration::from_hours(1));
        let first = pool.checkout().await.unwrap();
        let second = pool.checkout().await.unwrap();
        let (first_id, second_id) = (*first, *second);
        drop(second);
        drop(first);

        assert_eq!(*pool.checkout().await.unwrap(), first_id);
        let first = pool.checkout().await.unwrap();
        assert_eq!(*pool.checkout().await.unwrap(), second_id);
        drop(first);
    }

    #[tokio::test]
    async fn release_evicts_idle_resources() {
        let pool = pool(Duration::from_millis(50));
        let first = pool.checkout().await.unwrap();
        let second = pool.checkout().await.unwrap();
        let third = pool.checkout().await.unwrap();
        let third_id = *third;
        drop(first);
        drop(second);
        assert_eq!(idle_count(&pool), 2);

        time::sleep(Duration::from_millis(100)).await;
        drop(third);

        assert_eq!(idle_count(&pool), 1);
        assert_eq!(*pool.checkout().await.unwrap(), third_id);
    }
}
