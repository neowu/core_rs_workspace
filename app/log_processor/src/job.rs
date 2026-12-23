use framework::exception::Exception;
use framework::schedule::JobContext;
use framework::schedule::Scheduler;
use framework::time::Date;
use framework::time::SignedDuration;

use crate::monitor::Monitor;
use crate::state::AppState;

pub(crate) async fn archive_to_gcs_job(state: &AppState, context: JobContext) -> Result<(), Exception> {
    let yesterday = Date::add_days(context.scheduled_time.date(), -1)?;
    let (year, _, _) = yesterday.to_ymd();
    let date = yesterday.to_rfc3339();
    state
        .clickhouse
        .execute(
            "INSERT INTO FUNCTION gcs(gcs_archive, filename = ?) SELECT * FROM log.action WHERE toDate(timestamp) = ?",
            &[&format!("log/action/{year}/action-{date}.parquet"), &yesterday],
        )
        .await?;

    state
        .clickhouse
        .execute(
            "INSERT INTO FUNCTION gcs(gcs_archive, filename = ?) SELECT * FROM log.event WHERE toDate(timestamp) = ?",
            &[&format!("log/event/{year}/event-{date}.parquet"), &yesterday],
        )
        .await?;

    // no need to export stats into parquet, as it is time sensitive info
    Ok(())
}

pub(crate) fn schedule_monitors(monitor: &Monitor, scheduler: &mut Scheduler<AppState>) {
    if monitor.api.is_some() {
        // apis only change with a deployment, no need to check often
        scheduler.schedule_fixed_rate("api_monitor_job", api_monitor_job, SignedDuration::from_mins(10));
    }
}

async fn api_monitor_job(state: &AppState, _context: JobContext) -> Result<(), Exception> {
    state.monitor.check_apis().await
}
