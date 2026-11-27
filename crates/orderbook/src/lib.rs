//! Per-symbol depth registry with explicit availability accounting.
//!
//! Scope of this sprint: detect whether broker depth exists, track its state and
//! expose it with a status the decision layer can trust. Full incremental
//! reconstruction (delta application, queue position, checksum recovery) is
//! Phase 2 work; nothing here pretends to have it.

use std::collections::BTreeMap;

use quant_domain::book::{BookError, L2Book, MAX_BOOK_LEVELS};
use quant_domain::market::{BookSnapshot, BookStatus};
use quant_domain::Symbol;

/// Owns one [`L2Book`] per subscribed symbol.
#[derive(Debug, Clone)]
pub struct BookRegistry {
    books: BTreeMap<Symbol, L2Book>,
    stale_after_ms: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BookSummary {
    pub symbol: Symbol,
    pub status: BookStatus,
    pub bid_levels: usize,
    pub ask_levels: usize,
    pub updated_time_ns: i64,
    pub imbalance_top5: Option<rust_decimal::Decimal>,
    pub unavailable_reason: Option<String>,
}

impl BookRegistry {
    pub fn new(stale_after_ms: i64) -> Self {
        Self {
            books: BTreeMap::new(),
            stale_after_ms,
        }
    }

    pub fn ensure(&mut self, symbol: &Symbol, depth_supported: bool) -> &mut L2Book {
        let stale_after = self.stale_after_ms;
        let _ = stale_after;
        self.books.entry(symbol.clone()).or_insert_with(|| {
            let mut b = L2Book::new(symbol.clone(), MAX_BOOK_LEVELS);
            if !depth_supported {
                // Mark the symbol explicitly rather than leaving it in the
                // "no snapshot yet" state, so the dashboard can distinguish
                // "broker does not publish depth" from "we are waiting".
                let snap = BookSnapshot {
                    symbol: symbol.clone(),
                    status: BookStatus::Unavailable,
                    snapshot_id: 0,
                    sequence: None,
                    source_time_ns: 0,
                    bids: Vec::new(),
                    asks: Vec::new(),
                };
                let _ = b.apply_snapshot(&snap);
            }
            b
        })
    }

    pub fn get(&self, symbol: &Symbol) -> Option<&L2Book> {
        self.books.get(symbol)
    }

    /// Apply a snapshot. An unknown symbol is registered on first sight.
    pub fn apply(&mut self, snapshot: &BookSnapshot) -> Result<(), BookError> {
        let book = self
            .books
            .entry(snapshot.symbol.clone())
            .or_insert_with(|| L2Book::new(snapshot.symbol.clone(), MAX_BOOK_LEVELS));
        book.apply_snapshot(snapshot)
    }

    pub fn status_at(&self, symbol: &Symbol, now_wall_ns: i64) -> Option<BookStatus> {
        self.books
            .get(symbol)
            .map(|b| b.status_at(now_wall_ns, self.stale_after_ms))
    }

    pub fn summaries(&self, now_wall_ns: i64) -> Vec<BookSummary> {
        self.books
            .values()
            .map(|b| BookSummary {
                symbol: b.symbol().clone(),
                status: b.status_at(now_wall_ns, self.stale_after_ms),
                bid_levels: b.bids().len(),
                ask_levels: b.asks().len(),
                updated_time_ns: b.updated_time_ns(),
                imbalance_top5: b.imbalance(5),
                unavailable_reason: b.unavailable_reason().map(|s| s.to_string()),
            })
            .collect()
    }

    pub fn symbols(&self) -> Vec<Symbol> {
        self.books.keys().cloned().collect()
    }

    pub fn len(&self) -> usize {
        self.books.len()
    }

    pub fn is_empty(&self) -> bool {
        self.books.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quant_domain::market::BookLevel;
    use quant_domain::price::PriceTicks;
    use rust_decimal::Decimal;

    fn sym(s: &str) -> Symbol {
        Symbol::new(s).unwrap()
    }

    fn snapshot(symbol: &str, status: BookStatus) -> BookSnapshot {
        BookSnapshot {
            symbol: sym(symbol),
            status,
            snapshot_id: 1,
            sequence: Some(1),
            source_time_ns: 1_000,
            bids: vec![BookLevel {
                price: PriceTicks(100),
                quantity: Decimal::from(5),
            }],
            asks: vec![BookLevel {
                price: PriceTicks(102),
                quantity: Decimal::from(5),
            }],
        }
    }

    #[test]
    fn symbol_without_broker_depth_is_marked_unavailable() {
        let mut reg = BookRegistry::new(3_000);
        reg.ensure(&sym("EURUSD"), false);
        assert_eq!(
            reg.status_at(&sym("EURUSD"), 0),
            Some(BookStatus::Unavailable)
        );
        assert_eq!(reg.summaries(0)[0].bid_levels, 0);
    }

    #[test]
    fn unknown_symbol_is_registered_on_first_snapshot() {
        let mut reg = BookRegistry::new(3_000);
        assert!(reg.is_empty());
        reg.apply(&snapshot("GBPUSD", BookStatus::Available))
            .unwrap();
        assert_eq!(reg.len(), 1);
        assert_eq!(
            reg.status_at(&sym("GBPUSD"), 1_000),
            Some(BookStatus::Available)
        );
    }

    #[test]
    fn depth_goes_stale_without_updates() {
        let mut reg = BookRegistry::new(1_000);
        reg.apply(&snapshot("XAUUSD", BookStatus::Available))
            .unwrap();
        // Snapshot stamped at t = 1_000 ns.
        assert_eq!(
            reg.status_at(&sym("XAUUSD"), 1_000),
            Some(BookStatus::Available)
        );
        assert_eq!(
            reg.status_at(&sym("XAUUSD"), 500_000_000),
            Some(BookStatus::Available),
            "499 ms old is inside the 1 s threshold"
        );
        assert_eq!(
            reg.status_at(&sym("XAUUSD"), 3_000_000_000),
            Some(BookStatus::Stale),
            "3 s old is far outside the 1 s threshold"
        );
    }

    #[test]
    fn summaries_expose_imbalance_only_when_available() {
        let mut reg = BookRegistry::new(3_000);
        reg.apply(&snapshot("EURUSD", BookStatus::Available))
            .unwrap();
        reg.apply(&snapshot("GBPUSD", BookStatus::Unavailable))
            .unwrap();
        let s = reg.summaries(1_000);
        let eur = s.iter().find(|x| x.symbol.as_str() == "EURUSD").unwrap();
        let gbp = s.iter().find(|x| x.symbol.as_str() == "GBPUSD").unwrap();
        assert_eq!(eur.imbalance_top5, Some(Decimal::ZERO));
        assert_eq!(gbp.imbalance_top5, None);
    }
}
