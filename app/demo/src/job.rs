use framework::console;
use framework::exception::Exception;
use framework::schedule::JobContext;

use crate::state::AppState;

pub(crate) async fn demo_job(_state: &AppState, context: JobContext) -> Result<(), Exception> {
    console!("run demo job, scheduled_time={}", context.scheduled_time.to_rfc3339());
    Ok(())
}
