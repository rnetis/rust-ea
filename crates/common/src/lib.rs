//! Shared primitives: configuration, generated protobuf types, time and logging.
//!
//! This crate must stay free of trading logic so that every other crate can
//! depend on it without pulling in the quantitative stack.

pub mod config;
pub mod proto;
pub mod telemetry;
pub mod time;

/// Convenience alias used by application-level code.
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
