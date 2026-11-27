//! Structured logging setup.

use tracing_subscriber::EnvFilter;

/// Initialise the global tracing subscriber. Safe to call once per process.
///
/// `default_filter` is used when `RUST_LOG` is not set, e.g. `info` or
/// `quant_ingestion=debug,info`.
pub fn init(default_filter: &str) {
    let filter = EnvFilter::try_from_env("RUST_LOG")
        .or_else(|_| EnvFilter::try_new(default_filter))
        .unwrap_or_else(|_| EnvFilter::new("info"));

    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .with_thread_ids(false)
        .try_init();
}
