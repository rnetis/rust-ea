//! Append-only JSONL recording.
//!
//! One line per event, one file per process run, rotated by size. The writer is
//! synchronous and flushed after every batch: for the Phase 1 acceptance test
//! ("disconnect, reconnect, verify, replay") a durable log matters more than
//! peak throughput, and a batch is at most a handful of events.
//!
//! Writes hold a `std::sync::Mutex` and never await while holding it.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use quant_common::time::now_wall_ns;
use quant_ingestion::ports::{EventSink, SinkError};
use quant_ingestion::{RecordedEvent, RECORD_SCHEMA_VERSION};

#[derive(Debug)]
struct LogState {
    file: BufWriter<File>,
    path: PathBuf,
    bytes: u64,
    part: u32,
    prefix: String,
}

#[derive(Debug)]
pub struct JsonlEventLog {
    dir: PathBuf,
    max_file_bytes: u64,
    state: Mutex<LogState>,
    written: AtomicU64,
    files: Mutex<Vec<PathBuf>>,
}

impl JsonlEventLog {
    /// Create the directory and open the first segment.
    pub fn create(dir: impl AsRef<Path>, max_file_bytes: u64) -> std::io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let stamp = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let prefix = format!("events-{stamp}-p{}", std::process::id());
        let path = dir.join(format!("{prefix}-{}.jsonl", 1));
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let files = vec![path.clone()];
        Ok(Self {
            dir,
            max_file_bytes: max_file_bytes.max(1024),
            state: Mutex::new(LogState {
                file: BufWriter::with_capacity(64 * 1024, file),
                path,
                bytes: 0,
                part: 1,
                prefix,
            }),
            written: AtomicU64::new(0),
            files: Mutex::new(files),
        })
    }

    pub fn directory(&self) -> &Path {
        &self.dir
    }

    pub fn files(&self) -> Vec<PathBuf> {
        self.files.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    fn rotate_locked(
        state: &mut LogState,
        dir: &Path,
        _max_file_bytes: u64,
    ) -> std::io::Result<()> {
        state.file.flush()?;
        state.part += 1;
        let path = dir.join(format!("{}-{}.jsonl", state.prefix, state.part));
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        state.file = BufWriter::with_capacity(64 * 1024, file);
        state.path = path;
        state.bytes = 0;
        Ok(())
    }
}

#[async_trait::async_trait]
impl EventSink for JsonlEventLog {
    async fn append(&self, records: &[RecordedEvent]) -> Result<(), SinkError> {
        if records.is_empty() {
            return Ok(());
        }
        let mut buf = Vec::with_capacity(records.len() * 256);
        for record in records {
            if record.schema_version != RECORD_SCHEMA_VERSION {
                return Err(SinkError::Serialise(format!(
                    "record schema {} does not match {}",
                    record.schema_version, RECORD_SCHEMA_VERSION
                )));
            }
            serde_json::to_writer(&mut buf, record)
                .map_err(|e| SinkError::Serialise(e.to_string()))?;
            buf.push(b'\n');
        }

        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .file
            .write_all(&buf)
            .map_err(|e| SinkError::Io(e.to_string()))?;
        state
            .file
            .flush()
            .map_err(|e| SinkError::Io(e.to_string()))?;
        state.bytes += buf.len() as u64;

        if state.bytes >= self.max_file_bytes {
            let previous = state.path.clone();
            Self::rotate_locked(&mut state, &self.dir, self.max_file_bytes)
                .map_err(|e| SinkError::Io(e.to_string()))?;
            self.files
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(state.path.clone());
            tracing::info!(from = %previous.display(), to = %state.path.display(), "rotated recording");
        }

        self.written
            .fetch_add(records.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    async fn flush(&self) -> Result<(), SinkError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .file
            .flush()
            .map_err(|e| SinkError::Io(e.to_string()))?;
        state
            .file
            .get_ref()
            .sync_data()
            .map_err(|e| SinkError::Io(e.to_string()))?;
        Ok(())
    }

    fn describe(&self) -> String {
        format!("jsonl:{}", self.dir.display())
    }

    fn records_written(&self) -> u64 {
        self.written.load(Ordering::Relaxed)
    }
}

/// Read every record in a recording directory, in file order then line order.
///
/// A malformed line is an error: silently skipping corrupt records would make a
/// replay look correct when it is not.
pub fn read_records(dir: impl AsRef<Path>) -> Result<Vec<RecordedEvent>, std::io::Error> {
    let dir = dir.as_ref();
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().map(|x| x == "jsonl").unwrap_or(false))
        .collect();
    files.sort();

    let mut records = Vec::new();
    for path in files {
        let text = std::fs::read_to_string(&path)?;
        for (lineno, line) in text.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let record: RecordedEvent = serde_json::from_str(line).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{}:{}: {e}", path.display(), lineno + 1),
                )
            })?;
            records.push(record);
        }
    }
    Ok(records)
}

/// Convenience used by the bridge to stamp a fresh directory name.
///
/// A session directory must never be reused: two processes writing into the
/// same directory interleave two event streams and the second manifest
/// overwrites the first. The name is second-granular, so a restart inside the
/// same second falls back to a numeric suffix until a free name is found.
pub fn default_session_directory(root: &Path) -> PathBuf {
    let stamp = chrono::Utc::now().format("%Y%m%d-%H%M%S").to_string();
    let base = root.join(&stamp);
    if !base.exists() {
        return base;
    }
    for n in 2u32.. {
        let candidate = root.join(format!("{stamp}-{n}"));
        if !candidate.exists() {
            return candidate;
        }
    }
    unreachable!("the counter always reaches a name that does not exist")
}

/// Nanoseconds at open time, exposed for callers that need a session stamp.
pub fn open_time_ns() -> i64 {
    now_wall_ns()
}

#[cfg(test)]
mod tests {
    use super::*;
    use quant_ingestion::{RecordedPayload, RECORD_SCHEMA_VERSION};

    fn record(id: u64) -> RecordedEvent {
        RecordedEvent {
            schema_version: RECORD_SCHEMA_VERSION,
            event_id: id,
            symbol: "EURUSD".to_string(),
            source: "mt5".to_string(),
            account_alias: "acct".to_string(),
            event_type: "quote".to_string(),
            source_time_ns: id as i64,
            receive_time_ns: id as i64,
            receive_monotonic_ns: 0,
            sequence: Some(id),
            transit_latency_ms: 0,
            accepted: true,
            quality_flags: vec![],
            spread_ticks: Some(2),
            source_age_ms: Some(0),
            payload: RecordedPayload::Quote {
                bid_ticks: 108_500,
                ask_ticks: 108_502,
                last_ticks: None,
                bid_size: None,
                ask_size: None,
                tick_volume: Some(1),
            },
        }
    }

    #[tokio::test]
    async fn records_are_append_only_and_readable_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let log = JsonlEventLog::create(dir.path(), 1 << 20).unwrap();
        log.append(&[record(1), record(2)]).await.unwrap();
        log.append(&[record(3)]).await.unwrap();
        log.flush().await.unwrap();
        assert_eq!(log.records_written(), 3);

        let read_back = read_records(dir.path()).unwrap();
        assert_eq!(read_back.len(), 3);
        assert_eq!(
            read_back.iter().map(|r| r.event_id).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[tokio::test]
    async fn rotation_creates_a_new_segment() {
        let dir = tempfile::tempdir().unwrap();
        let log = JsonlEventLog::create(dir.path(), 1024).unwrap();
        for i in 0..40 {
            log.append(&[record(i)]).await.unwrap();
        }
        log.flush().await.unwrap();
        let files = log.files();
        assert!(files.len() > 1, "expected rotation, got {files:?}");
        assert_eq!(read_records(dir.path()).unwrap().len(), 40);
    }

    #[test]
    fn session_directories_are_never_reused() {
        let dir = tempfile::tempdir().unwrap();
        // Pre-create the name the clock would produce right now, twice over,
        // to prove the allocator does not hand out a directory that exists.
        let first = default_session_directory(dir.path());
        std::fs::create_dir_all(&first).unwrap();
        let second = default_session_directory(dir.path());
        assert_ne!(
            first, second,
            "an existing session directory must be skipped"
        );
        assert!(!second.exists());
    }

    #[tokio::test]
    async fn a_corrupt_line_is_reported_not_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let log = JsonlEventLog::create(dir.path(), 1 << 20).unwrap();
        log.append(&[record(1)]).await.unwrap();
        log.flush().await.unwrap();
        let path = log.files()[0].clone();
        let mut text = std::fs::read_to_string(&path).unwrap();
        text.push_str("{not json}\n");
        std::fs::write(&path, text).unwrap();
        assert!(read_records(dir.path()).is_err());
    }
}
