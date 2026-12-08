use std::sync::Arc;

use framework::exception::Exception;
use framework::schedule::JobContext;
use framework::time::Date;

use crate::AppState;

pub(crate) async fn archive_to_gcs_job(state: Arc<AppState>, context: JobContext) -> Result<(), Exception> {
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
