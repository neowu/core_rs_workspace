use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::task;
use tokio::time;
use tokio_util::task::TaskTracker;

use crate::exception::Exception;
use crate::log;
use crate::metrics::Counter;
use crate::metrics::Metrics;
use crate::span;

static EXECUTOR: OnceLock<Executor> = OnceLock::new();

pub fn start_executor() -> &'static Executor {
    EXECUTOR.get_or_init(Executor::default)
}

/// For CPU heavy or blocking work inside a handler: the runtime keeps serving on another thread, the
/// closure runs here, inside the current action, as the span `block`.
///
/// Panics on a current thread runtime.
pub fn block_in_place<R>(work: impl FnOnce() -> R) -> R {
    let _span = span!("block");
    #[expect(clippy::disallowed_methods, reason = "the wrapper every other caller goes through")]
    task::block_in_place(work)
}

#[macro_export]
macro_rules! spawn_action {
    ($name:literal, $task:expr) => {
        $crate::task::__spawn_action(
            $name,
            concat!(file!(), ":", line!()),
            concat!("task:", $name, "@", file!(), ":", line!()),
            $task,
        )
    };
}

#[doc(hidden)]
pub fn __spawn_action<T, R>(name: &'static str, location: &'static str, task_name: &'static str, task: T)
where
    T: Future<Output = Result<R, Exception>> + Send + 'static,
    R: Send + Sync + 'static,
{
    if let Some(executor) = EXECUTOR.get() {
        executor.spawn(name, location, task_name, task);
    } else {
        panic!("executor not initialized");
    }
}

#[derive(Default)]
pub struct Executor {
    executor: TaskExecutor,
    counter: Arc<Counter>,
}

impl Executor {
    fn spawn<T, R>(&self, name: &'static str, location: &'static str, task_name: &'static str, task: T)
    where
        T: Future<Output = Result<R, Exception>> + Send + 'static,
        R: Send + Sync + 'static,
    {
        let ref_ids = log::current_action_id().map(|id| vec![id]);

        let counter = Arc::clone(&self.counter);
        let spawned = self.executor.spawn(task_name, async move {
            let _counter = counter.increase();
            let _result = log::action("task", ref_ids, async {
                context!(task = name, location = location);
                task.await
            })
            .await;
        });
        if !spawned {
            console!("WARN executor is shut down, task rejected, task={task_name}");
        }
    }

    pub fn metrics(&self) -> impl Fn(&mut Metrics) + Send + 'static {
        let counter = Arc::clone(&self.counter);
        move |metrics| {
            metrics.add_stat("active_tasks", counter.max() as u64);
        }
    }

    pub async fn shutdown(&self, timeout: Duration) {
        if let Some(abandoned) = self.executor.shutdown(timeout).await {
            console!("WARN executor tasks still running after shutdown timeout, abandoned, tasks={abandoned:?}");
        } else {
            console!("executor stopped");
        }
    }
}

#[derive(Default)]
pub struct TaskExecutor {
    tracker: TaskTracker,
    tasks: Arc<Mutex<HashMap<u64, &'static str>>>,
    next_id: Arc<AtomicU64>,
}

struct TaskGuard {
    tasks: Arc<Mutex<HashMap<u64, &'static str>>>,
    id: u64,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.tasks.lock().unwrap().remove(&self.id);
    }
}

impl TaskExecutor {
    // names come from a fixed set per app: a literal, or interned once at registration. nothing
    // builds one per spawn, which is what the &'static str bound is here to enforce.
    // returns false if shutdown started, the task is dropped without running. the token is taken before the
    // closed check, so a task admitted here is always one shutdown waits for
    #[must_use = "false means the executor rejected the task without running it"]
    pub fn spawn<F>(&self, name: &'static str, task: F) -> bool
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let token = self.tracker.token();
        if self.tracker.is_closed() {
            return false;
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.tasks.lock().unwrap().insert(id, name);
        let tasks = Arc::clone(&self.tasks);
        tokio::spawn(async move {
            let _token = token;
            let _guard = TaskGuard { tasks, id };
            task.await;
        });
        true
    }

    // tasks still running at the timeout are not aborted, only named; the runtime drops them on exit
    pub async fn shutdown(&self, timeout: Duration) -> Option<Vec<&'static str>> {
        self.tracker.close();
        if time::timeout(timeout, self.tracker.wait()).await.is_ok() {
            return None;
        }
        let aborted: Vec<&'static str> = self.tasks.lock().unwrap().values().copied().collect();
        (!aborted.is_empty()).then_some(aborted)
    }
}
