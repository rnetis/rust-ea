//! Data-quality evaluation.
//!
//! Rules follow PRD §6.2: stale quotes block proposals, missing depth reduces
//! capability, excessive spread blocks trading, sequence gaps are recorded and
//! trigger recovery. A flag is either *informational* or *blocking*; blocking
//! flags make `verdict.accepted == false` and the event is still recorded so the
//! gap in the record is visible rather than invisible.

use quant_domain::market::{BookStatus, MarketEvent, MarketPayload};
use quant_domain::InstrumentSpec;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum QualityFlag {
    /// Source timestamp is older than the configured staleness threshold.
    StaleSource,
    /// Source timestamp is in the future beyond the clock-skew allowance.
    ClockSkew,
    /// Spread exceeds the instrument's ceiling.
    ExcessiveSpread,
    /// A per-stream sequence number was skipped.
    SequenceGap,
    /// A sequence number arrived after a higher one.
    OutOfOrder,
    /// A sequence number was seen twice.
    DuplicateSequence,
    /// The feed supplies no sequence numbers for this stream.
    NoSequence,
    /// Broker market depth is unavailable or incomplete for this symbol.
    BookUnavailable,
    /// Depth data is older than the configured threshold.
    BookStale,
    /// The event arrived later than the accepted maximum age.
    LateArrival,
    /// Symbol is not configured in the contract registry.
    UnknownSymbol,
}

impl QualityFlag {
    pub fn as_str(self) -> &'static str {
        match self {
            QualityFlag::StaleSource => "STALE_SOURCE",
            QualityFlag::ClockSkew => "CLOCK_SKEW",
            QualityFlag::ExcessiveSpread => "EXCESSIVE_SPREAD",
            QualityFlag::SequenceGap => "SEQUENCE_GAP",
            QualityFlag::OutOfOrder => "OUT_OF_ORDER",
            QualityFlag::DuplicateSequence => "DUPLICATE_SEQUENCE",
            QualityFlag::NoSequence => "NO_SEQUENCE",
            QualityFlag::BookUnavailable => "BOOK_UNAVAILABLE",
            QualityFlag::BookStale => "BOOK_STALE",
            QualityFlag::LateArrival => "LATE_ARRIVAL",
            QualityFlag::UnknownSymbol => "UNKNOWN_SYMBOL",
        }
    }

    /// A blocking flag prevents the event from being used for a decision.
    pub fn is_blocking(self) -> bool {
        !matches!(
            self,
            QualityFlag::NoSequence | QualityFlag::BookUnavailable | QualityFlag::BookStale
        )
    }
}

#[derive(Debug, Clone)]
pub struct QualityPolicy {
    pub stale_quote_ms: i64,
    pub stale_book_ms: i64,
    pub max_quote_age_ms: i64,
    pub max_clock_skew_ms: i64,
    pub default_max_spread_ticks: u32,
}

impl Default for QualityPolicy {
    fn default() -> Self {
        Self {
            stale_quote_ms: 2_000,
            stale_book_ms: 3_000,
            max_quote_age_ms: 60_000,
            max_clock_skew_ms: 30_000,
            default_max_spread_ticks: 40,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct QualityVerdict {
    pub accepted: bool,
    pub flags: Vec<QualityFlag>,
    pub spread_ticks: Option<i64>,
    pub source_age_ms: Option<i64>,
}

impl QualityVerdict {
    pub fn has(&self, flag: QualityFlag) -> bool {
        self.flags.contains(&flag)
    }
}

impl QualityPolicy {
    /// Evaluate one event. `now_wall_ns` is injectable so tests are deterministic.
    pub fn evaluate(
        &self,
        event: &MarketEvent,
        spec: &InstrumentSpec,
        now_wall_ns: i64,
    ) -> QualityVerdict {
        let mut flags = Vec::new();
        let age_ms = (now_wall_ns - event.source_time_ns) / 1_000_000;
        let mut spread_ticks = None;

        if age_ms > self.max_quote_age_ms {
            flags.push(QualityFlag::LateArrival);
        }
        if age_ms < -self.max_clock_skew_ms {
            flags.push(QualityFlag::ClockSkew);
        }

        match &event.payload {
            MarketPayload::Quote(q) => {
                spread_ticks = Some(q.spread_ticks());
                if age_ms > self.stale_quote_ms {
                    flags.push(QualityFlag::StaleSource);
                }
                let ceiling = if spec.max_spread_ticks > 0 {
                    spec.max_spread_ticks
                } else {
                    self.default_max_spread_ticks
                };
                if q.spread_ticks() > i64::from(ceiling) {
                    flags.push(QualityFlag::ExcessiveSpread);
                }
                if q.spread_ticks() <= 0 {
                    // Normalisation already rejects this, but a policy check
                    // must not depend on another layer having run.
                    flags.push(QualityFlag::ExcessiveSpread);
                }
                if event.sequence.is_none() {
                    flags.push(QualityFlag::NoSequence);
                }
            }
            MarketPayload::BookSnapshot(b) => {
                if b.status != BookStatus::Available {
                    flags.push(QualityFlag::BookUnavailable);
                }
                if age_ms > self.stale_book_ms {
                    flags.push(QualityFlag::BookStale);
                }
                if event.sequence.is_none() {
                    flags.push(QualityFlag::NoSequence);
                }
            }
            MarketPayload::BookUnavailable { .. } => {
                flags.push(QualityFlag::BookUnavailable);
                if event.sequence.is_none() {
                    flags.push(QualityFlag::NoSequence);
                }
            }
            MarketPayload::Trade(_) => {
                if age_ms > self.stale_quote_ms {
                    flags.push(QualityFlag::StaleSource);
                }
            }
        }

        let accepted = !flags.iter().any(|f| f.is_blocking());
        QualityVerdict {
            accepted,
            flags,
            spread_ticks,
            source_age_ms: Some(age_ms),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quant_domain::ids::{EventId, Symbol};
    use quant_domain::market::{FeedSource, Quote};
    use quant_domain::price::{PriceScale, PriceTicks};
    use rust_decimal::Decimal;

    fn eurusd_spec() -> quant_domain::InstrumentSpec {
        quant_domain::InstrumentSpec::new(
            Symbol::new("EURUSD").unwrap(),
            String::new(),
            PriceScale::new(Decimal::new(1, 5), 5).unwrap(),
            Decimal::from(100_000),
            Decimal::ONE,
            Decimal::new(1, 2),
            Decimal::from(100),
            Decimal::new(1, 2),
            "USD".to_string(),
            false,
            10,
            20,
            "dev".to_string(),
            0,
        )
        .unwrap()
    }

    fn quote_event(bid: i64, ask: i64, source_time_ns: i64) -> MarketEvent {
        MarketEvent {
            event_id: EventId(1),
            symbol: Symbol::new("EURUSD").unwrap(),
            source: FeedSource::mt5(),
            source_time_ns,
            receive_time_ns: source_time_ns,
            receive_monotonic_ns: 0,
            sequence: Some(1),
            payload: MarketPayload::Quote(Quote {
                bid: PriceTicks(bid),
                ask: PriceTicks(ask),
                last: None,
                bid_size: None,
                ask_size: None,
                tick_volume: None,
            }),
        }
    }

    const NOW: i64 = 1_795_780_000_000_000_000;

    #[test]
    fn fresh_tight_quote_is_accepted() {
        let p = QualityPolicy::default();
        let v = p.evaluate(&quote_event(108_500, 108_502, NOW), &eurusd_spec(), NOW);
        assert!(v.accepted);
        assert!(v.flags.is_empty(), "{:?}", v.flags);
        assert_eq!(v.spread_ticks, Some(2));
    }

    #[test]
    fn stale_quote_blocks() {
        let p = QualityPolicy::default();
        let stale = NOW - 5_000_000_000; // 5s old
        let v = p.evaluate(&quote_event(108_500, 108_502, stale), &eurusd_spec(), NOW);
        assert!(!v.accepted);
        assert!(v.has(QualityFlag::StaleSource));
    }

    #[test]
    fn excessive_spread_blocks() {
        let p = QualityPolicy::default();
        // 60 ticks vs a 10-tick ceiling for EURUSD in the dev spec.
        let v = p.evaluate(&quote_event(108_500, 108_560, NOW), &eurusd_spec(), NOW);
        assert!(!v.accepted);
        assert!(v.has(QualityFlag::ExcessiveSpread));
    }

    #[test]
    fn future_timestamp_is_a_clock_skew() {
        let p = QualityPolicy::default();
        let future = NOW + 120_000_000_000;
        let v = p.evaluate(&quote_event(108_500, 108_502, future), &eurusd_spec(), NOW);
        assert!(!v.accepted);
        assert!(v.has(QualityFlag::ClockSkew));
    }

    #[test]
    fn unavailable_book_is_flagged_but_not_blocking() {
        let p = QualityPolicy::default();
        let ev = MarketEvent {
            event_id: EventId(2),
            symbol: Symbol::new("EURUSD").unwrap(),
            source: FeedSource::mt5(),
            source_time_ns: NOW,
            receive_time_ns: NOW,
            receive_monotonic_ns: 0,
            sequence: None,
            payload: MarketPayload::BookUnavailable {
                reason: "not_supported".into(),
            },
        };
        let v = p.evaluate(&ev, &eurusd_spec(), NOW);
        assert!(
            v.accepted,
            "missing depth must not block the quote pipeline"
        );
        assert!(v.has(QualityFlag::BookUnavailable));
        assert!(v.has(QualityFlag::NoSequence));
    }

    #[test]
    fn late_arrival_is_blocking() {
        let p = QualityPolicy::default();
        let very_old = NOW - 120_000_000_000;
        let v = p.evaluate(
            &quote_event(108_500, 108_502, very_old),
            &eurusd_spec(),
            NOW,
        );
        assert!(v.has(QualityFlag::LateArrival));
        assert!(!v.accepted);
    }
}
