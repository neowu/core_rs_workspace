// only for their `release_max_level_off` features, which compile h2's unread `tracing` instrumentation out of
// release builds, see spec/third_party_instrumentation.md. `::log` is absolute: a bare `log` is the module below
use ::log as _;
use tracing as _;

pub mod api;
pub mod appender;
pub mod asset;
mod cgroup;
#[macro_use]
pub mod exception;
pub mod config;
pub mod http;
pub mod json;
#[macro_use]
pub mod log;
pub mod cloud;
pub mod metrics;
pub mod network;
pub mod number;
pub mod pool;
mod runtime;
pub mod schedule;
pub mod shell;
pub mod string;
pub mod system;
pub mod task;
pub mod time;
pub mod validate;
pub mod web;
