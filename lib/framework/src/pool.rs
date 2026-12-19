use std::collections::VecDeque;
use std::ops::Deref;
use std::ops::DerefMut;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use tokio::sync::Semaphore;
use tokio::sync::SemaphorePermit;
use tokio::time;

use crate::exception;
use crate::exception::Exception;
use crate::metrics::Counter;
use crate::metrics::CounterGuard;

pub trait ResourceManager {
    type Target: Sized;

    fn create(&self) -> impl Future<Output = Result<Self::Target, Exception>> + Send;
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
    semaphore: Semaphore,
    counter: Counter,
    manager: R,
    max_idle_time: Duration,
    max_life_time: Duration,
    checkout_timeout: Duration,
}

impl<R> ResourcePool<R>
where
    R: ResourceManager,
{
    pub fn new(
        manager: R,
        capacity: usize,
        max_idle_time: Duration,
        max_life_time: Duration,
        checkout_timeout: Duration,
    ) -> ResourcePool<R> {
        ResourcePool {
            storage: Mutex::new(VecDeque::with_capacity(capacity)),
            semaphore: Semaphore::new(capacity),
            counter: Counter::default(),
            manager,
            max_idle_time,
            max_life_time,
            checkout_timeout,
        }
    }

    // the timeout covers the whole checkout, a stalled create must not hold the permit forever
    pub async fn checkout(&'_ self) -> Result<ResourceGuard<'_, R>, Exception> {
        match time::timeout(self.checkout_timeout, self.acquire()).await {
            Ok(result) => result,
            Err(_) => Err(exception!("timeout")),
        }
    }

    async fn acquire(&'_ self) -> Result<ResourceGuard<'_, R>, Exception> {
        let Ok(permit) = self.semaphore.acquire().await else {
            return Err(exception!("pool is closed"));
        };
        let counter = self.counter.increase();

        let resource = loop {
            // most recently returned first, the rest go cold at the front and are evicted at release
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
                    // an idle resource is trusted without validation up to max_idle_time, unless closed while idle
                    if !R::is_closed(&res.item)
                        && res.created_time.elapsed() < self.max_life_time
                        && res.return_time.elapsed() < self.max_idle_time
                    {
                        break res;
                    }
                }
            }
        };

        Ok(ResourceGuard { resource: Some(resource), pool: self, _permit: permit, _counter: counter })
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
    _permit: SemaphorePermit<'a>,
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
            self.pool.storage.lock().unwrap().push_back(resource);
        }
        // storage is ordered by return time, the longest idle is at the front
        let max_idle_time = self.pool.max_idle_time;
        let mut storage = self.pool.storage.lock().unwrap();
        while storage.pop_front_if(|resource| resource.return_time.elapsed() >= max_idle_time).is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU32;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use tokio::time;

    use super::ResourceManager;
    use super::ResourcePool;
    use crate::exception::Exception;

    struct TestResource {
        id: u32,
        closed: AtomicBool,
    }

    #[derive(Default)]
    struct TestManager {
        next_id: AtomicU32,
    }

    impl ResourceManager for TestManager {
        type Target = TestResource;

        async fn create(&self) -> Result<TestResource, Exception> {
            Ok(TestResource { id: self.next_id.fetch_add(1, Ordering::Relaxed), closed: AtomicBool::new(false) })
        }

        fn is_closed(item: &TestResource) -> bool {
            item.closed.load(Ordering::Relaxed)
        }
    }

    fn pool(max_idle_time: Duration, max_life_time: Duration) -> ResourcePool<TestManager> {
        ResourcePool::new(TestManager::default(), 4, max_idle_time, max_life_time, Duration::from_secs(5))
    }

    fn idle_count(pool: &ResourcePool<TestManager>) -> usize {
        pool.storage.lock().unwrap().len()
    }

    #[tokio::test]
    async fn checkout_reuses_most_recently_returned() {
        let pool = pool(Duration::from_hours(1), Duration::from_hours(1));
        let first = pool.checkout().await.unwrap();
        let second = pool.checkout().await.unwrap();
        let (first_id, second_id) = (first.id, second.id);
        drop(second);
        drop(first);

        let first = pool.checkout().await.unwrap();
        assert_eq!(first.id, first_id);
        assert_eq!(pool.checkout().await.unwrap().id, second_id);
    }

    #[tokio::test]
    async fn checkout_drops_idle_resource() {
        let pool = pool(Duration::from_millis(50), Duration::from_hours(1));
        let first = pool.checkout().await.unwrap();
        let first_id = first.id;
        drop(first);

        time::sleep(Duration::from_millis(100)).await;

        assert_ne!(pool.checkout().await.unwrap().id, first_id);
    }

    #[tokio::test]
    async fn checkout_drops_resources_closed_while_idle() {
        let pool = pool(Duration::from_hours(1), Duration::from_hours(1));
        let first = pool.checkout().await.unwrap();
        let second = pool.checkout().await.unwrap();
        let second_id = second.id;
        drop(first);
        drop(second);
        for resource in pool.storage.lock().unwrap().iter() {
            resource.item.closed.store(true, Ordering::Relaxed);
        }

        let third = pool.checkout().await.unwrap();
        assert!(third.id > second_id);
        assert_eq!(idle_count(&pool), 0);
    }

    #[tokio::test]
    async fn checkout_drops_resource_past_life_time() {
        let pool = pool(Duration::from_hours(1), Duration::from_millis(50));
        let first = pool.checkout().await.unwrap();
        let second = pool.checkout().await.unwrap();
        let first_id = first.id;
        drop(first);

        time::sleep(Duration::from_millis(100)).await;
        drop(second);

        assert_eq!(idle_count(&pool), 1);
        assert_ne!(pool.checkout().await.unwrap().id, first_id);
    }

    #[tokio::test]
    async fn release_evicts_idle_resources() {
        let pool = pool(Duration::from_millis(50), Duration::from_hours(1));
        let first = pool.checkout().await.unwrap();
        let second = pool.checkout().await.unwrap();
        let third = pool.checkout().await.unwrap();
        let third_id = third.id;
        drop(first);
        drop(second);
        assert_eq!(idle_count(&pool), 2);

        time::sleep(Duration::from_millis(100)).await;
        drop(third);

        assert_eq!(idle_count(&pool), 1);
        assert_eq!(pool.checkout().await.unwrap().id, third_id);
    }
}
