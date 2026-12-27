mod cache;
mod client;
mod connection;
mod resp;
mod string;

pub use cache::Cache;
pub use client::Valkey;
pub use client::ValkeyConfig;
pub use string::ValkeyString;

pub mod error_code {
    use framework::exception::ErrorCode;

    // lint: expect(unused_pub) api for other workspaces
    pub const VALKEY_ERROR: ErrorCode = ErrorCode::new("VALKEY_ERROR");
    pub(crate) const CACHE_STORE_FAILED: ErrorCode = ErrorCode::new("CACHE_STORE_FAILED");
    pub(crate) const INVALID_CACHE_DATA: ErrorCode = ErrorCode::new("INVALID_CACHE_DATA");
}
