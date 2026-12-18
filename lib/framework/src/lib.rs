// only for their `release_max_level_off` features, which compile h2's unread `tracing` instrumentation out of
// release builds, see spec/third_party_instrumentation.md. `::log` is absolute: a bare `log` is the module below
use ::log as _;
use tracing as _;

// `#[derive(ApiType)]` expands to `framework::api` paths, which must resolve within this crate too
extern crate self as framework;

pub mod api;
pub mod appender;
pub mod asset;
pub mod config;
pub mod exception;
pub mod handler;
pub mod http;
pub mod json;
pub mod log;
pub mod metrics;
// lint: expect(unused_pub) exposes hostname to the HTTP integration tests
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
