//! Ingestion: validation, sequencing and recording of normalised market events.
//!
//! Pipeline order is fixed and deliberate:
//!
//! ```text
//! normalised event -> sequence tracking -> quality validation -> recording -> bus
//! ```
//!
//! Nothing downstream may see an event before it is on disk. The append-only
//! recording is the authoritative artefact; every derived series must be
//! reproducible from it.

pub mod pipeline;
pub mod ports;
pub mod quality;
pub mod record;
pub mod sequence;

pub use pipeline::{IngestOutcome, IngestStatsSnapshot, IngestionPipeline};
pub use ports::{EventSink, SinkError};
pub use quality::{QualityFlag, QualityPolicy, QualityVerdict};
pub use record::{RecordedBookLevel, RecordedEvent, RecordedPayload, RECORD_SCHEMA_VERSION};
pub use sequence::{SequenceTracker, SequenceVerdict};
