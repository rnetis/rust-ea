//! Persistence adapters.
//!
//! Two stores, two jobs:
//!  * the **append-only JSONL recording** is authoritative for the Phase 1
//!    market-data prototype - a plain, inspectable, deterministic event log;
//!  * **PostgreSQL/TimescaleDB** (feature `postgres`) is the query store used by
//!    the operational schema in `migrations/`.
//!
//! Parquet archiving of the raw log is Phase 2 work; the JSONL log is kept
//! lossless so that conversion can happen later without touching the source.

pub mod jsonl;
pub mod replay;
pub mod session;

#[cfg(feature = "postgres")]
pub mod postgres;

pub use jsonl::JsonlEventLog;
pub use replay::{IntoMarketEvent, OrderingReport, Recording, ReplayError};
pub use session::{ManifestInstrument, SessionManifest};
