//! Market data event types.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::ids::{EventId, Symbol};
use crate::price::{PriceScale, PriceTicks};

/// Identifier of the feed an event came from, e.g. `mt5:<broker>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FeedSource(pub String);

impl FeedSource {
    pub fn mt5() -> Self {
        Self("mt5".to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for FeedSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Aggressor side of a print, when the feed can tell us. Never guessed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Aggressor {
    Buyer,
    Seller,
    /// MT5 tick flags did not identify the initiating side.
    Unknown,
}

/// Top-of-book state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Quote {
    pub bid: PriceTicks,
    pub ask: PriceTicks,
    pub last: Option<PriceTicks>,
    pub bid_size: Option<Decimal>,
    pub ask_size: Option<Decimal>,
    pub tick_volume: Option<u64>,
}

impl Quote {
    /// Spread in ticks. Negative for a crossed/locked book, which validation
    /// then rejects; the arithmetic is intentionally not clamped here.
    pub fn spread_ticks(&self) -> i64 {
        self.ask.diff(self.bid)
    }

    /// Midpoint as a decimal. The mid is a *derived statistic*, so decimal
    /// arithmetic is acceptable here (it is never used as an order price).
    pub fn mid(&self, scale: &PriceScale) -> Decimal {
        (scale.to_price(self.bid) + scale.to_price(self.ask)) / Decimal::from(2)
    }

    pub fn is_valid(&self) -> bool {
        self.bid.as_i64() > 0 && self.ask.as_i64() > self.bid.as_i64()
    }

    pub fn validate(&self) -> Result<(), MarketDataError> {
        if self.bid.as_i64() <= 0 {
            return Err(MarketDataError::NonPositiveBid(self.bid.as_i64()));
        }
        if self.ask.as_i64() <= 0 {
            return Err(MarketDataError::NonPositiveAsk(self.ask.as_i64()));
        }
        if self.ask.as_i64() <= self.bid.as_i64() {
            return Err(MarketDataError::CrossedQuote {
                bid: self.bid.as_i64(),
                ask: self.ask.as_i64(),
            });
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum MarketDataError {
    #[error("bid must be positive, got {0} ticks")]
    NonPositiveBid(i64),
    #[error("ask must be positive, got {0} ticks")]
    NonPositiveAsk(i64),
    #[error("locked or crossed quote: bid {bid} >= ask {ask} ticks")]
    CrossedQuote { bid: i64, ask: i64 },
    #[error("depth quantity must not be negative: {0}")]
    NegativeQuantity(String),
    #[error("book levels are not ordered: level {level} ({price}) after {previous}")]
    UnorderedLevel {
        level: usize,
        price: i64,
        previous: i64,
    },
    #[error("market depth is not available for this symbol")]
    DepthUnavailable,
}

/// One price level of a market-depth snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: PriceTicks,
    pub quantity: Decimal,
}

/// Explicit availability of broker-provided market depth.
///
/// MT5 market depth is broker-dependent. `Unavailable` is a first-class state:
/// the platform never fabricates liquidity to fill the gap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BookStatus {
    Available,
    Unavailable,
    Stale,
    Incomplete,
    Recovering,
}

impl BookStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            BookStatus::Available => "AVAILABLE",
            BookStatus::Unavailable => "UNAVAILABLE",
            BookStatus::Stale => "STALE",
            BookStatus::Incomplete => "INCOMPLETE",
            BookStatus::Recovering => "RECOVERING",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "AVAILABLE" => Some(BookStatus::Available),
            "UNAVAILABLE" => Some(BookStatus::Unavailable),
            "STALE" => Some(BookStatus::Stale),
            "INCOMPLETE" => Some(BookStatus::Incomplete),
            "RECOVERING" => Some(BookStatus::Recovering),
            _ => None,
        }
    }

    /// Only a fully available book may feed microstructure features that are
    /// allowed to influence a trade decision.
    pub fn is_usable(self) -> bool {
        matches!(self, BookStatus::Available)
    }
}

impl std::fmt::Display for BookStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A full depth snapshot exactly as received.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BookSnapshot {
    pub symbol: Symbol,
    pub status: BookStatus,
    pub snapshot_id: u64,
    pub sequence: Option<u64>,
    pub source_time_ns: i64,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
}

impl BookSnapshot {
    pub fn best_bid(&self) -> Option<PriceTicks> {
        self.bids.first().map(|l| l.price)
    }

    pub fn best_ask(&self) -> Option<PriceTicks> {
        self.asks.first().map(|l| l.price)
    }

    /// Reject structurally impossible books rather than storing them.
    pub fn validate(&self) -> Result<(), MarketDataError> {
        for level in self.bids.iter().chain(self.asks.iter()) {
            if level.quantity < Decimal::ZERO {
                return Err(MarketDataError::NegativeQuantity(
                    level.quantity.to_string(),
                ));
            }
        }
        for (i, w) in self.bids.windows(2).enumerate() {
            if w[1].price >= w[0].price {
                return Err(MarketDataError::UnorderedLevel {
                    level: i + 1,
                    price: w[1].price.as_i64(),
                    previous: w[0].price.as_i64(),
                });
            }
        }
        for (i, w) in self.asks.windows(2).enumerate() {
            if w[1].price <= w[0].price {
                return Err(MarketDataError::UnorderedLevel {
                    level: i + 1,
                    price: w[1].price.as_i64(),
                    previous: w[0].price.as_i64(),
                });
            }
        }
        if let (Some(bid), Some(ask)) = (self.best_bid(), self.best_ask()) {
            if bid >= ask {
                return Err(MarketDataError::CrossedQuote {
                    bid: bid.as_i64(),
                    ask: ask.as_i64(),
                });
            }
        }
        Ok(())
    }
}

/// A single executed print.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Trade {
    pub price: PriceTicks,
    pub volume: Option<Decimal>,
    /// MT5 "tick volume" is a count of price changes, not centralised volume.
    pub tick_volume: Option<u64>,
    pub aggressor: Aggressor,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MarketPayload {
    Quote(Quote),
    Trade(Trade),
    BookSnapshot(BookSnapshot),
    /// Depth is not served by this broker for this symbol, or is unavailable
    /// right now. The reason is retained for the audit trail.
    BookUnavailable {
        reason: String,
    },
}

impl MarketPayload {
    pub fn kind(&self) -> &'static str {
        match self {
            MarketPayload::Quote(_) => "quote",
            MarketPayload::Trade(_) => "trade",
            MarketPayload::BookSnapshot(_) => "book_snapshot",
            MarketPayload::BookUnavailable { .. } => "book_unavailable",
        }
    }
}

/// A normalised market event. This is the unit that is validated, recorded,
/// replayed and archived - never a derived or resampled value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarketEvent {
    pub event_id: EventId,
    pub symbol: Symbol,
    pub source: FeedSource,
    /// Broker/MT5 timestamp, stored verbatim (nanoseconds).
    pub source_time_ns: i64,
    /// Local wall clock at reception (nanoseconds since epoch, UTC).
    pub receive_time_ns: i64,
    /// Local monotonic clock at reception, only for latency measurement.
    pub receive_monotonic_ns: u64,
    pub sequence: Option<u64>,
    pub payload: MarketPayload,
}

impl MarketEvent {
    pub fn age_ms(&self, now_wall_ns: i64) -> i64 {
        (now_wall_ns - self.source_time_ns) / 1_000_000
    }

    /// Transport latency: receive wall clock minus source stamp, milliseconds.
    pub fn transit_latency_ms(&self) -> i64 {
        (self.receive_time_ns - self.source_time_ns) / 1_000_000
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn scale() -> PriceScale {
        PriceScale::new(Decimal::from_str("0.00001").unwrap(), 5).unwrap()
    }

    #[test]
    fn spread_is_computed_in_ticks() {
        let q = Quote {
            bid: PriceTicks(108_500),
            ask: PriceTicks(108_502),
            last: None,
            bid_size: None,
            ask_size: None,
            tick_volume: None,
        };
        assert_eq!(q.spread_ticks(), 2);
        assert_eq!(q.mid(&scale()), Decimal::from_str("1.08501").unwrap());
        assert!(q.validate().is_ok());
    }

    #[test]
    fn crossed_quotes_are_rejected() {
        let q = Quote {
            bid: PriceTicks(108_502),
            ask: PriceTicks(108_500),
            last: None,
            bid_size: None,
            ask_size: None,
            tick_volume: None,
        };
        assert!(q.spread_ticks() < 0);
        assert!(matches!(
            q.validate(),
            Err(MarketDataError::CrossedQuote { .. })
        ));
    }

    #[test]
    fn zero_bid_is_rejected() {
        let q = Quote {
            bid: PriceTicks(0),
            ask: PriceTicks(108_500),
            last: None,
            bid_size: None,
            ask_size: None,
            tick_volume: None,
        };
        assert!(matches!(
            q.validate(),
            Err(MarketDataError::NonPositiveBid(0))
        ));
    }

    #[test]
    fn snapshot_validation_detects_unordered_and_negative_levels() {
        let sym = Symbol::new("EURUSD").unwrap();
        let good = BookSnapshot {
            symbol: sym.clone(),
            status: BookStatus::Available,
            snapshot_id: 1,
            sequence: None,
            source_time_ns: 0,
            bids: vec![
                BookLevel {
                    price: PriceTicks(108_500),
                    quantity: Decimal::from(3),
                },
                BookLevel {
                    price: PriceTicks(108_499),
                    quantity: Decimal::from(2),
                },
            ],
            asks: vec![
                BookLevel {
                    price: PriceTicks(108_501),
                    quantity: Decimal::from(4),
                },
                BookLevel {
                    price: PriceTicks(108_502),
                    quantity: Decimal::from(1),
                },
            ],
        };
        good.validate().expect("valid book");

        let mut unordered = good.clone();
        unordered.bids.swap(0, 1);
        assert!(unordered.validate().is_err());

        let mut negative = good.clone();
        negative.asks[0].quantity = Decimal::from(-1);
        assert!(negative.validate().is_err());
    }

    #[test]
    fn book_status_parsing_is_explicit() {
        assert_eq!(BookStatus::parse("available"), Some(BookStatus::Available));
        assert_eq!(BookStatus::parse("nonsense"), None);
        assert!(!BookStatus::Unavailable.is_usable());
        assert!(BookStatus::Available.is_usable());
    }
}
