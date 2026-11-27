//! Level-2 book state with explicit quality accounting.
//!
//! The book keeps at most 20 levels per side (PRD §5.3). It is a *reconstruction*
//! of whatever the broker actually publishes; when the broker publishes nothing
//! the book is marked `Unavailable` and every derived microstructure feature is
//! marked unusable downstream. Fabricated liquidity is never substituted.

use rust_decimal::Decimal;

use crate::ids::Symbol;
use crate::market::{BookLevel, BookSnapshot, BookStatus, MarketDataError};
use crate::price::{PriceScale, PriceTicks};

pub const MAX_BOOK_LEVELS: usize = 20;

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum BookError {
    #[error("invalid snapshot: {0}")]
    Invalid(#[from] MarketDataError),
    #[error("snapshot belongs to {found} but the book tracks {expected}")]
    SymbolMismatch { found: String, expected: String },
    #[error("depth is unavailable for {0}")]
    Unavailable(Symbol),
}

/// Reconstructed depth for a single symbol.
#[derive(Debug, Clone)]
pub struct L2Book {
    symbol: Symbol,
    status: BookStatus,
    bids: Vec<BookLevel>,
    asks: Vec<BookLevel>,
    snapshot_id: u64,
    sequence: Option<u64>,
    updated_time_ns: i64,
    max_levels: usize,
    /// Reason retained when status is not `Available`.
    unavailable_reason: Option<String>,
}

impl L2Book {
    pub fn new(symbol: Symbol, max_levels: usize) -> Self {
        Self {
            symbol,
            status: BookStatus::Unavailable,
            bids: Vec::new(),
            asks: Vec::new(),
            snapshot_id: 0,
            sequence: None,
            updated_time_ns: 0,
            max_levels: max_levels.min(MAX_BOOK_LEVELS),
            unavailable_reason: Some("no snapshot received yet".to_string()),
        }
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn status(&self) -> BookStatus {
        self.status
    }

    pub fn unavailable_reason(&self) -> Option<&str> {
        self.unavailable_reason.as_deref()
    }

    pub fn bids(&self) -> &[BookLevel] {
        &self.bids
    }

    pub fn asks(&self) -> &[BookLevel] {
        &self.asks
    }

    pub fn best_bid(&self) -> Option<PriceTicks> {
        self.bids.first().map(|l| l.price)
    }

    pub fn best_ask(&self) -> Option<PriceTicks> {
        self.asks.first().map(|l| l.price)
    }

    pub fn sequence(&self) -> Option<u64> {
        self.sequence
    }

    pub fn updated_time_ns(&self) -> i64 {
        self.updated_time_ns
    }

    /// Apply a snapshot. Snapshots that declare `UNAVAILABLE` clear the book and
    /// are recorded as an explicit state change, not an error.
    pub fn apply_snapshot(&mut self, snap: &BookSnapshot) -> Result<(), BookError> {
        if snap.symbol != self.symbol {
            return Err(BookError::SymbolMismatch {
                found: snap.symbol.to_string(),
                expected: self.symbol.to_string(),
            });
        }
        if snap.status != BookStatus::Available {
            self.bids.clear();
            self.asks.clear();
            self.status = snap.status;
            self.snapshot_id = snap.snapshot_id;
            self.sequence = snap.sequence;
            self.updated_time_ns = snap.source_time_ns;
            self.unavailable_reason = None;
            return Ok(());
        }

        snap.validate()?;

        let mut bids = snap.bids.clone();
        let mut asks = snap.asks.clone();
        bids.sort_by_key(|a| std::cmp::Reverse(a.price));
        asks.sort_by_key(|a| a.price);
        bids.truncate(self.max_levels);
        asks.truncate(self.max_levels);
        bids.retain(|l| l.quantity > Decimal::ZERO);
        asks.retain(|l| l.quantity > Decimal::ZERO);

        if bids.is_empty() || asks.is_empty() {
            // A one-sided book cannot price a trade; keep it but mark it
            // incomplete so the decision layer refuses to use it.
            self.status = BookStatus::Incomplete;
        } else {
            self.status = BookStatus::Available;
        }
        self.bids = bids;
        self.asks = asks;
        self.snapshot_id = snap.snapshot_id;
        self.sequence = snap.sequence;
        self.updated_time_ns = snap.source_time_ns;
        self.unavailable_reason = None;
        Ok(())
    }

    /// Status at a given wall-clock instant, accounting for staleness.
    pub fn status_at(&self, now_wall_ns: i64, stale_after_ms: i64) -> BookStatus {
        match self.status {
            BookStatus::Available | BookStatus::Incomplete => {
                let age_ms = (now_wall_ns - self.updated_time_ns) / 1_000_000;
                if age_ms > stale_after_ms {
                    BookStatus::Stale
                } else {
                    self.status
                }
            }
            other => other,
        }
    }

    pub fn total_bid_quantity(&self, levels: usize) -> Decimal {
        self.bids.iter().take(levels).map(|l| l.quantity).sum()
    }

    pub fn total_ask_quantity(&self, levels: usize) -> Decimal {
        self.asks.iter().take(levels).map(|l| l.quantity).sum()
    }

    /// Order-book imbalance with distance weighting `w_i = 1 / (i + 1)`.
    ///
    /// Returns `None` when no depth is available: `Some(0.0)` would imply a
    /// balanced book, which is a different statement entirely.
    pub fn imbalance(&self, levels: usize) -> Option<Decimal> {
        if self.status != BookStatus::Available {
            return None;
        }
        let n = levels.min(self.max_levels);
        let mut bid_w = Decimal::ZERO;
        let mut ask_w = Decimal::ZERO;
        for (i, l) in self.bids.iter().take(n).enumerate() {
            bid_w += l.quantity / Decimal::from(i as u64 + 1);
        }
        for (i, l) in self.asks.iter().take(n).enumerate() {
            ask_w += l.quantity / Decimal::from(i as u64 + 1);
        }
        let total = bid_w + ask_w;
        if total.is_zero() {
            return None;
        }
        Some((bid_w - ask_w) / total)
    }

    /// Depth-weighted microprice: `(ask*q_bid + bid*q_ask) / (q_bid + q_ask)`.
    pub fn microprice(&self, scale: &PriceScale) -> Option<Decimal> {
        if self.status != BookStatus::Available {
            return None;
        }
        let bid = self.bids.first()?;
        let ask = self.asks.first()?;
        let total = bid.quantity + ask.quantity;
        if total.is_zero() {
            return None;
        }
        let bid_px = scale.to_price(bid.price);
        let ask_px = scale.to_price(ask.price);
        Some((ask_px * bid.quantity + bid_px * ask.quantity) / total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn scale() -> PriceScale {
        PriceScale::new(Decimal::from_str("0.00001").unwrap(), 5).unwrap()
    }

    fn sym() -> Symbol {
        Symbol::new("EURUSD").unwrap()
    }

    fn snap(bids: &[(i64, i64)], asks: &[(i64, i64)], status: BookStatus) -> BookSnapshot {
        BookSnapshot {
            symbol: sym(),
            status,
            snapshot_id: 7,
            sequence: Some(1),
            source_time_ns: 1_000_000_000,
            bids: bids
                .iter()
                .map(|(p, q)| BookLevel {
                    price: PriceTicks(*p),
                    quantity: Decimal::from(*q),
                })
                .collect(),
            asks: asks
                .iter()
                .map(|(p, q)| BookLevel {
                    price: PriceTicks(*p),
                    quantity: Decimal::from(*q),
                })
                .collect(),
        }
    }

    #[test]
    fn balanced_book_has_zero_imbalance() {
        let mut book = L2Book::new(sym(), MAX_BOOK_LEVELS);
        book.apply_snapshot(&snap(
            &[(108_500, 5), (108_499, 4)],
            &[(108_501, 5), (108_502, 4)],
            BookStatus::Available,
        ))
        .unwrap();
        assert_eq!(book.imbalance(2), Some(Decimal::ZERO));
    }

    #[test]
    fn imbalance_sign_follows_the_heavier_side() {
        let mut book = L2Book::new(sym(), MAX_BOOK_LEVELS);
        book.apply_snapshot(&snap(
            &[(108_500, 9)],
            &[(108_501, 1)],
            BookStatus::Available,
        ))
        .unwrap();
        let obi = book.imbalance(5).unwrap();
        assert!(obi > Decimal::ZERO);
        assert_eq!(obi, Decimal::from_str("0.8").unwrap());
    }

    #[test]
    fn microprice_leans_toward_the_thin_side() {
        let mut book = L2Book::new(sym(), MAX_BOOK_LEVELS);
        book.apply_snapshot(&snap(
            &[(108_500, 9)],
            &[(108_501, 1)],
            BookStatus::Available,
        ))
        .unwrap();
        let micro = book.microprice(&scale()).unwrap();
        let bid = scale().to_price(PriceTicks(108_500));
        let ask = scale().to_price(PriceTicks(108_501));
        assert!(micro > bid && micro < ask);
    }

    #[test]
    fn unavailable_book_reports_no_features() {
        let mut book = L2Book::new(sym(), MAX_BOOK_LEVELS);
        book.apply_snapshot(&snap(&[], &[], BookStatus::Unavailable))
            .unwrap();
        assert_eq!(book.status(), BookStatus::Unavailable);
        assert_eq!(book.imbalance(5), None);
        assert_eq!(book.microprice(&scale()), None);
        assert!(matches!(
            book.apply_snapshot(&snap(&[(1, 1)], &[(2, 1)], BookStatus::Unavailable)),
            Ok(())
        ));
    }

    #[test]
    fn book_becomes_stale_after_the_threshold() {
        let mut book = L2Book::new(sym(), MAX_BOOK_LEVELS);
        book.apply_snapshot(&snap(
            &[(108_500, 5)],
            &[(108_501, 5)],
            BookStatus::Available,
        ))
        .unwrap();
        let now = 1_000_000_000 + 3_000_000_000; // +3s
        assert_eq!(book.status_at(now, 5_000), BookStatus::Available);
        assert_eq!(book.status_at(now, 1_000), BookStatus::Stale);
    }

    #[test]
    fn levels_are_capped_at_twenty_and_sorted() {
        let bids: Vec<(i64, i64)> = (0..40).map(|i| (108_500 - i, 1)).collect();
        let asks: Vec<(i64, i64)> = (1..41).map(|i| (108_500 + i, 1)).collect();
        let mut book = L2Book::new(sym(), 64);
        book.apply_snapshot(&snap(&bids, &asks, BookStatus::Available))
            .unwrap();
        assert_eq!(book.bids().len(), MAX_BOOK_LEVELS);
        assert_eq!(book.asks().len(), MAX_BOOK_LEVELS);
        assert_eq!(book.best_bid(), Some(PriceTicks(108_500)));
        assert_eq!(book.best_ask(), Some(PriceTicks(108_501)));
    }

    #[test]
    fn snapshot_for_another_symbol_is_refused() {
        let mut book = L2Book::new(sym(), MAX_BOOK_LEVELS);
        let mut wrong = snap(&[(1, 1)], &[(2, 1)], BookStatus::Available);
        wrong.symbol = Symbol::new("GBPUSD").unwrap();
        assert!(matches!(
            book.apply_snapshot(&wrong),
            Err(BookError::SymbolMismatch { .. })
        ));
    }
}
