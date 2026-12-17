use std::collections::HashMap;
use std::sync::Arc;

use http::Method;
use http::StatusCode;
use serde::Deserialize;

use crate::exception;
use crate::exception::Exception;
use crate::schedule::JobContext;
use crate::schedule::Schedule;
use crate::schedule::Scheduler;
use crate::task::TaskExecutor;
use crate::time::DateTime;
use crate::time::Offset;
use crate::web::error_code::NOT_FOUND;
use crate::web::request::Request;
use crate::web::response::Response;
use crate::web::router::Router;

struct JobState<S> {
    state: Arc<S>,
    timezone: Offset,
    schedules: HashMap<&'static str, Arc<Schedule<S>>>,
    executor: Arc<TaskExecutor>,
}

#[derive(Deserialize)]
struct TriggerJobRequest {
    job: String,
}

async fn trigger_job<S>(state: &JobState<S>, mut request: Request) -> Result<Response, Exception> {
    let TriggerJobRequest { job } = request.json().await?;
    let schedule = state
        .schedules
        .get(job.as_str())
        .ok_or_else(|| exception!(severity = Warn, code = NOT_FOUND, "job not found, name={job}"))?;
    let context = JobContext { name: schedule.name, scheduled_time: DateTime::now().with_timezone(state.timezone) };
    if !(schedule.job)(&state.executor, Arc::clone(&state.state), context) {
        return Err(exception!(severity = Warn, "scheduler is shut down, job={job}"));
    }
    Ok(Response::empty().status(StatusCode::ACCEPTED))
}

impl<S> Scheduler<S>
where
    S: Send + Sync + 'static,
{
    /// `PUT /_sys/job/trigger` with `{"job": "name"}` triggers a job.
    /// No access control, served by the sys server on loopback, added by `System::add_sys_routes`.
    // lint: expect(unused_pub) api for other workspaces, to wire the scheduler by hand
    pub fn routes(&self, state: Arc<S>) -> Router {
        let schedules = self.schedules.iter().map(|schedule| (schedule.name, Arc::clone(schedule))).collect();
        let state = JobState { state, timezone: self.timezone, schedules, executor: Arc::clone(&self.executor) };
        Router::state(Arc::new(state)).route(Method::PUT, "/_sys/job/trigger", trigger_job).into()
    }
}
