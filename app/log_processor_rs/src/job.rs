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
            "INSERT INTO FUNCTION gcs(gcs_archive, filename = ?) SELECT * FROM log.action_rs WHERE toDate(timestamp) = ?",
            &[&format!("log/action_rs/{year}/action_rs-{date}.parquet"), &yesterday],
        )
        .await?;
    Ok(())
}

pub(crate) fn schedule_monitors(monitor: &Monitor, scheduler: &mut Scheduler<AppState>) {
    if monitor.kube.is_some() {
        scheduler.schedule_fixed_rate("kube_monitor_job", kube_monitor_job, SignedDuration::from_secs(30));
    }
    if !monitor.es.is_empty() {
        scheduler.schedule_fixed_rate("es_monitor_job", es_monitor_job, SignedDuration::from_secs(10));
    }
    if !monitor.nats.is_empty() {
        scheduler.schedule_fixed_rate("nats_monitor_job", nats_monitor_job, SignedDuration::from_secs(10));
    }
}

async fn kube_monitor_job(state: &AppState, _context: JobContext) -> Result<(), Exception> {
    state.monitor.check_kube().await
}

async fn es_monitor_job(state: &AppState, _context: JobContext) -> Result<(), Exception> {
    state.monitor.collect_es().await
}

async fn nats_monitor_job(state: &AppState, _context: JobContext) -> Result<(), Exception> {
    state.monitor.collect_nats().await
}
