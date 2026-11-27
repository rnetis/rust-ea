//! The archive record: what actually lands on disk.
//!
//! This is deliberately a *separate* type from `MarketEvent`. The record carries
//! the reception stamps, the quality verdict and the payload in a flat,
//! forward-compatible shape, so that the archive remains readable after the
//! in-memory domain types evolve. Prices are stored as integer ticks; the
//! session manifest holds the tick size and digits needed to render them.

use serde::{Deserialize, Serialize};

use quant_domain::market::{MarketEvent, MarketPayload};
use quant_domain::price::PriceScale;

use crate::quality::QualityVerdict;

/// Version of the archive record schema (independent of the wire schema).
pub const RECORD_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordedBookLevel {
    /// 0 = bid, 1 = ask.
    pub side: u8,
    pub level: u16,
    pub price_ticks: i64,
    pub quantity: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "payload_type", rename_all = "snake_case")]
pub enum RecordedPayload {
    Quote {
        bid_ticks: i64,
        ask_ticks: i64,
        last_ticks: Option<i64>,
        bid_size: Option<String>,
        ask_size: Option<String>,
        tick_volume: Option<u64>,
    },
    BookSnapshot {
        status: String,
        snapshot_id: u64,
        levels: Vec<RecordedBookLevel>,
    },
    BookUnavailable {
        reason: String,
    },
    Trade {
        price_ticks: i64,
        volume: Option<String>,
        tick_volume: Option<u64>,
        aggressor: String,
    },
}

/// One archived event, including the quality verdict reached at ingestion time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RecordedEvent {
    pub schema_version: u32,
    pub event_id: u64,
    pub symbol: String,
    pub source: String,
    pub account_alias: String,
    /// "quote", "book_snapshot", "book_unavailable" or "trade".
    pub event_type: String,
    pub source_time_ns: i64,
    pub receive_time_ns: i64,
    pub receive_monotonic_ns: u64,
    pub sequence: Option<u64>,
    /// Wall-clock transit latency, for monitoring only.
    pub transit_latency_ms: i64,
    pub accepted: bool,
    pub quality_flags: Vec<String>,
    pub spread_ticks: Option<i64>,
    pub source_age_ms: Option<i64>,
    pub payload: RecordedPayload,
}

impl RecordedEvent {
    pub fn from_event(
        event: &MarketEvent,
        account_alias: &str,
        verdict: &QualityVerdict,
        _scale: &PriceScale,
    ) -> Self {
        let payload = match &event.payload {
            MarketPayload::Quote(q) => RecordedPayload::Quote {
                bid_ticks: q.bid.as_i64(),
                ask_ticks: q.ask.as_i64(),
                last_ticks: q.last.map(|l| l.as_i64()),
                bid_size: q.bid_size.map(|d| d.to_string()),
                ask_size: q.ask_size.map(|d| d.to_string()),
                tick_volume: q.tick_volume,
            },
            MarketPayload::BookSnapshot(b) => {
                let mut levels = Vec::with_capacity(b.bids.len() + b.asks.len());
                for (i, l) in b.bids.iter().enumerate() {
                    levels.push(RecordedBookLevel {
                        side: 0,
                        level: i as u16,
                        price_ticks: l.price.as_i64(),
                        quantity: l.quantity.to_string(),
                    });
                }
                for (i, l) in b.asks.iter().enumerate() {
                    levels.push(RecordedBookLevel {
                        side: 1,
                        level: i as u16,
                        price_ticks: l.price.as_i64(),
                        quantity: l.quantity.to_string(),
                    });
                }
                RecordedPayload::BookSnapshot {
                    status: b.status.as_str().to_string(),
                    snapshot_id: b.snapshot_id,
                    levels,
                }
            }
            MarketPayload::BookUnavailable { reason } => RecordedPayload::BookUnavailable {
                reason: reason.clone(),
            },
            MarketPayload::Trade(t) => RecordedPayload::Trade {
                price_ticks: t.price.as_i64(),
                volume: t.volume.map(|d| d.to_string()),
                tick_volume: t.tick_volume,
                aggressor: match t.aggressor {
                    quant_domain::market::Aggressor::Buyer => "BUYER",
                    quant_domain::market::Aggressor::Seller => "SELLER",
                    quant_domain::market::Aggressor::Unknown => "UNKNOWN",
                }
                .to_string(),
            },
        };

        Self {
            schema_version: RECORD_SCHEMA_VERSION,
            event_id: event.event_id.0,
            symbol: event.symbol.to_string(),
            source: event.source.to_string(),
            account_alias: account_alias.to_string(),
            event_type: event.payload.kind().to_string(),
            source_time_ns: event.source_time_ns,
            receive_time_ns: event.receive_time_ns,
            receive_monotonic_ns: event.receive_monotonic_ns,
            sequence: event.sequence,
            transit_latency_ms: (event.receive_time_ns - event.source_time_ns) / 1_000_000,
            accepted: verdict.accepted,
            quality_flags: verdict
                .flags
                .iter()
                .map(|f| f.as_str().to_string())
                .collect(),
            spread_ticks: verdict.spread_ticks,
            source_age_ms: verdict.source_age_ms,
            payload,
        }
    }
}
