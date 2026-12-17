use std::sync::Arc;

use framework::api::ApiDefinition;
use framework::exception::Exception;
use framework::json::to_json;
use framework::schedule::JobContext;
use framework::schedule::Scheduler;
use framework::system::CancellationToken;
use framework::time::DateTime;
use framework::time::Offset;
use framework::time::SignedDuration;
use framework::time::Time;
use framework_macro::e2e_test;
use tokio::runtime::Builder;
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::spawn_blocking;

const EAST_8: Offset = Offset::new(8, 0);
const INTERVAL: SignedDuration = SignedDuration::from_hours(6);
const DAILY_TIME: Time = Time::new(2, 30, 0);

struct AppState {
    runs: UnboundedSender<JobContext>,
}

async fn fixed_rate_job(state: &AppState, context: JobContext) -> Result<(), Exception> {
    state.runs.send(context)?;
    Ok(())
}

async fn daily_job(state: &AppState, context: JobContext) -> Result<(), Exception> {
    state.runs.send(context)?;
    Ok(())
}

// days of schedule run in no time on a paused clock: the scheduler only sleeps between firings, and the
// current thread runtime skips to the next timer whenever it is idle
#[e2e_test]
async fn schedule() -> Result<(), Exception> {
    let mut scheduler = Scheduler::new(EAST_8);
    scheduler.schedule_fixed_rate("fixed_rate", fixed_rate_job, INTERVAL);
    scheduler.schedule_daily("daily", daily_job, DAILY_TIME);

    // what `System::add_api` adds to `/_sys/api`
    let mut api = ApiDefinition::new(env!("CARGO_PKG_NAME"));
    scheduler.api()(&mut api);
    let api = to_json(&api)?;
    assert!(api.contains(r#"{"name":"daily","trigger":"daily","time":"02:30:00","timezone":"+08:00"}"#), "api={api}");
    assert!(api.contains(r#"{"name":"fixed_rate","trigger":"fixed_rate","interval_secs":21600}"#), "api={api}");

    let (sender, mut receiver) = mpsc::unbounded_channel();
    let state = Arc::new(AppState { runs: sender });
    let scheduler_state = Arc::clone(&state);

    let before = DateTime::now();
    // its own thread, the paused clock needs a current thread runtime
    let (fixed_rate_runs, daily_runs) = spawn_blocking(move || {
        let runtime = Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
        runtime.block_on(async {
            // the test drives shutdown itself, System only cancels on a signal
            let shutdown_signal = CancellationToken::new();
            let scheduler = tokio::spawn(scheduler.start(scheduler_state, shutdown_signal.clone()));

            let mut fixed_rate_runs = vec![];
            let mut daily_runs = vec![];
            while daily_runs.len() < 3 {
                let context = receiver.recv().await.unwrap();
                match context.name {
                    "fixed_rate" => fixed_rate_runs.push(context.scheduled_time),
                    "daily" => daily_runs.push(context.scheduled_time),
                    name => panic!("unknown job, name={name}"),
                }
            }

            shutdown_signal.cancel();
            scheduler.await.unwrap();
            (fixed_rate_runs, daily_runs)
        })
    })
    .await
    .unwrap();
    let after = DateTime::now();

    assert_eq!(Arc::strong_count(&state), 1, "scheduler and its jobs must release the state once stopped");

    // first run after the initial delay, then every interval from the scheduled time, not from when the job ran
    let initial_delay = SignedDuration::from_secs(3);
    let first = fixed_rate_runs[0];
    assert!(first >= before.add_duration(initial_delay)? && first <= after.add_duration(initial_delay)?);
    assert!(fixed_rate_runs.len() >= 8, "2 days between 3 daily runs, runs={fixed_rate_runs:?}");
    for runs in fixed_rate_runs.windows(2) {
        assert_eq!(runs[1] - runs[0], INTERVAL, "runs={fixed_rate_runs:?}");
    }

    // the next 02:30 in the scheduler timezone, then every day
    let first = daily_runs[0];
    assert!(first > before && first - before <= SignedDuration::from_days(1), "before={before:?}, first={first:?}");
    for run in &daily_runs {
        assert_eq!(run.timezone(), EAST_8);
        assert_eq!(run.time(), DAILY_TIME);
    }
    assert_eq!(daily_runs[1].date(), first.date().add_days(1)?);
    assert_eq!(daily_runs[2].date(), first.date().add_days(2)?);

    Ok(())
}
