use framework_clickhouse::ClickHouse;

use crate::alert::AlertService;
use crate::monitor::Monitor;

pub(crate) struct AppState {
    pub(crate) clickhouse: ClickHouse,
    pub(crate) alert_service: AlertService,
    pub(crate) monitor: Monitor,
}
