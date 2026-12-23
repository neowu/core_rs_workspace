use framework_postgres::Database;

pub(crate) struct AppState {
    pub(crate) db: Database,
}
