//! Output ports of the ingestion layer.

use crate::record::RecordedEvent;

#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    #[error("io error writing recording: {0}")]
    Io(String),
    #[error("serialisation error: {0}")]
    Serialise(String),
    #[error("storage backend rejected the batch: {0}")]
    Backend(String),
    #[error("sink is closed")]
    Closed,
}

/// Destination for normalised, validated records.
///
/// Implementations must be append-only: a record that has been acknowledged must
/// never be rewritten or reordered.
#[async_trait::async_trait]
pub trait EventSink: Send + Sync {
    async fn append(&self, records: &[RecordedEvent]) -> Result<(), SinkError>;
    /// Durability barrier. Called on shutdown and periodically by the writer.
    async fn flush(&self) -> Result<(), SinkError>;
    /// Human-readable identifier for logs and the health endpoint.
    fn describe(&self) -> String;
    /// Count of records acknowledged by this sink.
    fn records_written(&self) -> u64;
}

/// Sink that discards records. Used only for benchmarks and unit tests where
/// persistence is not the subject under test.
#[derive(Debug, Default)]
pub struct NullSink {
    written: std::sync::atomic::AtomicU64,
}

impl NullSink {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl EventSink for NullSink {
    async fn append(&self, records: &[RecordedEvent]) -> Result<(), SinkError> {
        self.written
            .fetch_add(records.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    async fn flush(&self) -> Result<(), SinkError> {
        Ok(())
    }

    fn describe(&self) -> String {
        "null".to_string()
    }

    fn records_written(&self) -> u64 {
        self.written.load(std::sync::atomic::Ordering::Relaxed)
    }
}
