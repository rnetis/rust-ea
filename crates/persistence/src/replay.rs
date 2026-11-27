//! Replaying a recording.
//!
//! Replay is the acceptance test for the whole data pipeline: the same file must
//! produce the same events, in the same order, with the same digest, every time.
//! Ordering problems found in the file are *reported*, never repaired.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use quant_domain::market::{
    BookLevel, BookSnapshot, BookStatus, FeedSource, MarketEvent, MarketPayload, Quote, Trade,
};
use quant_domain::price::PriceTicks;
use quant_domain::{InstrumentSpec, Symbol};
use quant_ingestion::{RecordedEvent, RecordedPayload};

use crate::jsonl::read_records;
use crate::session::SessionManifest;

#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    #[error("cannot read recording: {0}")]
    Io(#[from] std::io::Error),
    #[error("manifest is unusable: {0}")]
    Manifest(String),
    #[error("record {event_id} is unusable: {reason}")]
    Record { event_id: u64, reason: String },
}

/// Structural summary of the ordering inside a recording.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct OrderingReport {
    pub records: usize,
    pub streams: usize,
    /// Events whose source timestamp went backwards within their stream.
    pub out_of_order: usize,
    /// Largest backward step in milliseconds.
    pub max_backstep_ms: i64,
    pub duplicate_event_ids: usize,
    pub first_source_time_ns: Option<i64>,
    pub last_source_time_ns: Option<i64>,
    pub per_stream_out_of_order: BTreeMap<String, usize>,
}

impl OrderingReport {
    pub fn is_clean(&self) -> bool {
        self.out_of_order == 0 && self.duplicate_event_ids == 0
    }
}

/// A loaded recording plus its manifest.
#[derive(Debug, Clone)]
pub struct Recording {
    pub directory: PathBuf,
    pub manifest: SessionManifest,
    pub records: Vec<RecordedEvent>,
}

impl Recording {
    pub fn load(dir: impl AsRef<Path>) -> Result<Self, ReplayError> {
        let dir = dir.as_ref().to_path_buf();
        let manifest = SessionManifest::read(&dir)?;
        let records = read_records(&dir)?;
        Ok(Self {
            directory: dir,
            manifest,
            records,
        })
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Contract specifications captured with the recording.
    pub fn specs(&self) -> Result<BTreeMap<Symbol, InstrumentSpec>, ReplayError> {
        let mut out = BTreeMap::new();
        for inst in &self.manifest.instruments {
            let spec = inst
                .to_spec()
                .map_err(|e| ReplayError::Manifest(format!("{}: {e}", inst.symbol)))?;
            out.insert(spec.symbol.clone(), spec);
        }
        Ok(out)
    }

    /// SHA-256 over the canonical serialisation of every record.
    ///
    /// This digest is what makes "replayed deterministically" checkable: the
    /// same bytes must yield the same digest on every run and every machine.
    pub fn digest(&self) -> String {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        for record in &self.records {
            let bytes = serde_json::to_vec(record).expect("records are serialisable");
            hasher.update(&bytes);
            hasher.update(b"\n");
        }
        hex::encode(hasher.finalize())
    }

    /// Check timestamp ordering per `(symbol, kind)` stream.
    pub fn ordering(&self) -> OrderingReport {
        let mut report = OrderingReport {
            records: self.records.len(),
            ..Default::default()
        };
        let mut last_seen: BTreeMap<(String, String), i64> = BTreeMap::new();
        let mut ids: std::collections::HashSet<u64> = std::collections::HashSet::new();

        for record in &self.records {
            if !ids.insert(record.event_id) {
                report.duplicate_event_ids += 1;
            }
            report.first_source_time_ns = Some(
                report
                    .first_source_time_ns
                    .map_or(record.source_time_ns, |v| v.min(record.source_time_ns)),
            );
            report.last_source_time_ns = Some(
                report
                    .last_source_time_ns
                    .map_or(record.source_time_ns, |v| v.max(record.source_time_ns)),
            );

            let key = (record.symbol.clone(), record.event_type.clone());
            if let Some(previous) = last_seen.get(&key) {
                if record.source_time_ns < *previous {
                    report.out_of_order += 1;
                    let backstep_ms = (previous - record.source_time_ns) / 1_000_000;
                    report.max_backstep_ms = report.max_backstep_ms.max(backstep_ms);
                    let label = format!("{}:{}", record.symbol, record.event_type);
                    *report.per_stream_out_of_order.entry(label).or_insert(0) += 1;
                }
            }
            let entry = last_seen.entry(key).or_insert(record.source_time_ns);
            *entry = (*entry).max(record.source_time_ns);
        }
        report.streams = last_seen.len();
        report
    }

    /// Convert archived records back into domain events.
    pub fn events(&self) -> impl Iterator<Item = Result<MarketEvent, ReplayError>> + '_ {
        self.records.iter().map(|r| r.to_market_event())
    }
}

/// Rebuild a domain event from an archived record.
///
/// Implemented as a trait because `RecordedEvent` lives in `quant-ingestion`:
/// the archive does not know about replay, only replay knows how to read the
/// archive.
pub trait IntoMarketEvent {
    fn to_market_event(&self) -> Result<MarketEvent, ReplayError>;
}

impl IntoMarketEvent for RecordedEvent {
    fn to_market_event(&self) -> Result<MarketEvent, ReplayError> {
        let symbol = Symbol::new(&self.symbol).map_err(|e| ReplayError::Record {
            event_id: self.event_id,
            reason: e.to_string(),
        })?;
        let payload = match &self.payload {
            RecordedPayload::Quote {
                bid_ticks,
                ask_ticks,
                last_ticks,
                bid_size,
                ask_size,
                tick_volume,
            } => MarketPayload::Quote(Quote {
                bid: PriceTicks(*bid_ticks),
                ask: PriceTicks(*ask_ticks),
                last: last_ticks.map(PriceTicks),
                bid_size: parse_dec(bid_size, self.event_id)?,
                ask_size: parse_dec(ask_size, self.event_id)?,
                tick_volume: *tick_volume,
            }),
            RecordedPayload::BookSnapshot {
                status,
                snapshot_id,
                levels,
            } => {
                let status = BookStatus::parse(status).ok_or_else(|| ReplayError::Record {
                    event_id: self.event_id,
                    reason: format!("unknown book status `{status}`"),
                })?;
                let mut bids = Vec::new();
                let mut asks = Vec::new();
                for l in levels {
                    let level = BookLevel {
                        price: PriceTicks(l.price_ticks),
                        quantity: rust_decimal::Decimal::from_str_exact(&l.quantity).map_err(|e| {
                            ReplayError::Record {
                                event_id: self.event_id,
                                reason: format!("book quantity `{}`: {e}", l.quantity),
                            }
                        })?,
                    };
                    match l.side {
                        0 => bids.push(level),
                        1 => asks.push(level),
                        other => {
                            return Err(ReplayError::Record {
                                event_id: self.event_id,
                                reason: format!("unknown side {other}"),
                            })
                        }
                    }
                }
                MarketPayload::BookSnapshot(BookSnapshot {
                    symbol: symbol.clone(),
                    status,
                    snapshot_id: *snapshot_id,
                    sequence: self.sequence,
                    source_time_ns: self.source_time_ns,
                    bids,
                    asks,
                })
            }
            RecordedPayload::BookUnavailable { reason } => MarketPayload::BookUnavailable {
                reason: reason.clone(),
            },
            RecordedPayload::Trade {
                price_ticks,
                volume,
                tick_volume,
                aggressor,
            } => MarketPayload::Trade(Trade {
                price: PriceTicks(*price_ticks),
                volume: parse_dec(volume, self.event_id)?,
                tick_volume: *tick_volume,
                aggressor: match aggressor.as_str() {
                    "BUYER" => quant_domain::market::Aggressor::Buyer,
                    "SELLER" => quant_domain::market::Aggressor::Seller,
                    _ => quant_domain::market::Aggressor::Unknown,
                },
            }),
        };

        Ok(MarketEvent {
            event_id: quant_domain::ids::EventId(self.event_id),
            symbol,
            source: FeedSource(self.source.clone()),
            source_time_ns: self.source_time_ns,
            receive_time_ns: self.receive_time_ns,
            receive_monotonic_ns: self.receive_monotonic_ns,
            sequence: self.sequence,
            payload,
        })
    }
}

fn parse_dec(
    value: &Option<String>,
    event_id: u64,
) -> Result<Option<rust_decimal::Decimal>, ReplayError> {
    value
        .as_ref()
        .map(|v| {
            rust_decimal::Decimal::from_str_exact(v).map_err(|e| ReplayError::Record {
                event_id,
                reason: format!("decimal `{v}`: {e}"),
            })
        })
        .transpose()
}
