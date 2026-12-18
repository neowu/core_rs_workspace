use std::any::type_name;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt as _;
use tokio::task::JoinSet;
use tokio::time;
use tokio_util::sync::CancellationToken;

use crate::api::ApiDefinition;
use crate::api::JobDefinition;
use crate::api::JobTrigger;
use crate::console;
use crate::context;
use crate::handler::Handler;
use crate::log;
use crate::log::action;
use crate::schedule::trigger::Trigger;
use crate::task::TaskExecutor;
use crate::time::DateTime;
use crate::time::Offset;
use crate::time::SignedDuration;
use crate::time::Time;
use crate::warn;

mod routes;
mod trigger;

mod error_code {
    use crate::exception::ErrorCode;

    pub(super) const MANUAL_OPERATION: ErrorCode = ErrorCode::new("MANUAL_OPERATION");
}

pub struct JobContext {
    // lint: expect(unused_pub) api for other workspaces
    pub name: &'static str,
    /// Scheduled time in the scheduler timezone.
    pub scheduled_time: DateTime,
}

type Job<S> = Box<dyn Fn(&TaskExecutor, Arc<S>, JobContext) -> bool + Send + Sync>;

struct Schedule<S> {
    name: &'static str,
    job: Job<S>,
    trigger: Trigger,
}

pub struct Scheduler<S> {
    timezone: Offset,
    schedules: Vec<Arc<Schedule<S>>>,
    executor: Arc<TaskExecutor>,
}

impl<S> Scheduler<S>
where
    S: Send + Sync + 'static,
{
    pub fn new(timezone: Offset) -> Scheduler<S> {
        Scheduler { timezone, schedules: Vec::new(), executor: Arc::new(TaskExecutor::default()) }
    }

    pub fn schedule_fixed_rate<J>(&mut self, name: &'static str, job: J, interval: SignedDuration)
    where
        J: for<'a> Handler<'a, S, JobContext> + Copy,
    {
        assert!(interval.is_positive(), "interval must be positive, interval={interval:?}");
        self.add_job(name, job, Trigger::FixedRate(interval));
    }

    pub fn schedule_daily<J>(&mut self, name: &'static str, job: J, time: Time)
    where
        J: for<'a> Handler<'a, S, JobContext> + Copy,
    {
        self.add_job(name, job, Trigger::Daily(time));
    }

    fn add_job<J>(&mut self, name: &'static str, job: J, trigger: Trigger)
    where
        J: for<'a> Handler<'a, S, JobContext> + Copy,
    {
        let job: Job<S> =
            Box::new(move |executor, state, context| executor.spawn(name, process_job(job, state, context)));
        self.schedules.push(Arc::new(Schedule { name, job, trigger }));
    }

    /// The jobs added so far, added by `System::add_api`.
    // lint: expect(unused_pub) api for other workspaces, to wire the scheduler by hand
    pub fn api(&self) -> impl FnOnce(&mut ApiDefinition) + 'static {
        let mut jobs = Vec::with_capacity(self.schedules.len());
        for schedule in &self.schedules {
            let trigger = match schedule.trigger {
                Trigger::FixedRate(interval) => JobTrigger::FixedRate { interval_secs: interval.as_secs() },
                Trigger::Daily(time) => JobTrigger::Daily { time, timezone: format!("{:?}", self.timezone) },
            };
            jobs.push(JobDefinition { name: schedule.name, trigger });
        }
        move |api| {
            for job in jobs {
                api.add_job(job);
            }
        }
    }

    /// Started by `System::start_scheduler`, or by hand with `System::start_service`.
    // lint: expect(unused_pub) api for other workspaces, to wire the scheduler by hand
    pub async fn start(self, state: Arc<S>, shutdown_signal: CancellationToken) {
        assert!(!self.schedules.is_empty(), "scheduler does not have any jobs");

        console!("start scheduler");

        let timezone = self.timezone;
        let mut handles = JoinSet::new();
        for schedule in self.schedules {
            let state = Arc::clone(&state);
            let shutdown_signal = shutdown_signal.clone();
            let executor = Arc::clone(&self.executor);
            handles.spawn(async move {
                let mut previous = DateTime::now().with_timezone(timezone);
                let mut first = true;
                loop {
                    let next = schedule.trigger.next(previous, first);
                    first = false;
                    let context = JobContext { name: schedule.name, scheduled_time: next };
                    let waiting_time = Duration::try_from((context.scheduled_time - previous).0)
                        .expect("next scheduled time must be after previous");
                    previous = context.scheduled_time;

                    let name = context.name;
                    let scheduled_time = context.scheduled_time.to_rfc3339();
                    console!("job scheduled, name={name}, scheduled_time={scheduled_time}");

                    tokio::select! {
                        () = shutdown_signal.cancelled() => {
                            return;
                        }
                        () = time::sleep(waiting_time) => {
                            let state = Arc::clone(&state);
                            // never rejected: the executor is shut down after these loops end
                            let _ = (schedule.job)(&executor, state, context);
                        }
                    }
                }
            });
        }
        handles.join_all().await;
        if let Some(abandoned) = self.executor.shutdown(Duration::from_secs(15)).await {
            console!("WARN job still running after shutdown timeout, abandoned, jobs={abandoned:?}");
        }
        console!("scheduler stopped");
    }
}

fn process_job<S, J>(job: J, state: Arc<S>, context: JobContext) -> impl Future<Output = ()> + Send
where
    S: Send + Sync + 'static,
    J: for<'a> Handler<'a, S, JobContext>,
{
    let ref_ids = log::current_action_id().map(|id| vec![id.as_str().to_owned()]);
    let triggered = ref_ids.is_some(); // must be triggered thru the sys route
    action("job", ref_ids, async move {
        context!(
            job = context.name,
            scheduled_time = context.scheduled_time.to_rfc3339(),
            fn = type_name::<J>()
        );
        if triggered {
            warn!(error_code = error_code::MANUAL_OPERATION, "trigger job manually");
        }
        job.handle(&state, context).await
    })
    .map(drop)
}
