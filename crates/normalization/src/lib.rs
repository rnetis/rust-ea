//! Normalisation: convert wire messages into validated domain events.
//!
//! This is the only place where text prices become tick counts. Everything
//! downstream works with typed domain values, so a malformed price cannot leak
//! past this boundary. Unknown or unconfigured symbols are rejected rather than
//! silently dropped: a missing symbol is an operational problem the operator
//! must see.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};

use rust_decimal::Decimal;

use quant_common::time::{now_monotonic_ns, now_wall_ns};
use quant_domain::ids::EventId;
use quant_domain::market::{
    Aggressor, BookLevel, BookSnapshot, BookStatus, FeedSource, MarketEvent, MarketPayload, Quote,
    Trade,
};
use quant_domain::price::{PriceScale, PriceTicks};
use quant_domain::{InstrumentSpec, SpecError, Symbol};
use quant_mt5_gateway::wire::{ClientMsg, WireExecutionReport, WireSpec};

/// Broker contract specifications currently known to the process.
#[derive(Debug, Default, Clone)]
pub struct SpecRegistry {
    specs: BTreeMap<Symbol, InstrumentSpec>,
}

impl SpecRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, spec: InstrumentSpec) {
        self.specs.insert(spec.symbol.clone(), spec);
    }

    pub fn get(&self, symbol: &Symbol) -> Option<&InstrumentSpec> {
        self.specs.get(symbol)
    }

    pub fn len(&self) -> usize {
        self.specs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.specs.is_empty()
    }

    pub fn symbols(&self) -> Vec<Symbol> {
        self.specs.keys().cloned().collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Symbol, &InstrumentSpec)> {
        self.specs.iter()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum NormalizeError {
    #[error("symbol `{0}` is not configured; refusing to guess a contract specification")]
    UnknownSymbol(String),
    #[error("symbol `{0}` is not a specification of this instrument")]
    WrongSymbol(String),
    #[error("invalid {field} price `{value}`: {source}")]
    InvalidPrice {
        field: &'static str,
        value: String,
        #[source]
        source: quant_domain::PriceError,
    },
    #[error("invalid {field} quantity `{value}`: {source}")]
    InvalidQuantity {
        field: &'static str,
        value: String,
        #[source]
        source: rust_decimal::Error,
    },
    #[error("{field} is required but was empty")]
    EmptyField { field: &'static str },
    #[error("quote rejected: {0}")]
    InvalidQuote(#[from] quant_domain::MarketDataError),
    #[error("unknown book status `{0}`")]
    UnknownBookStatus(String),
    #[error("invalid book level: {0}")]
    InvalidBookLevel(String),
    #[error("contract specification rejected: {0}")]
    InvalidSpec(#[from] SpecError),
    #[error("expected a {expected} message, got {got}")]
    WrongMessage {
        expected: &'static str,
        got: &'static str,
    },
}

/// Converts wire messages into domain events, assigning event ids in arrival
/// order so that a recording can be replayed deterministically.
pub struct Normalizer {
    /// Shared across gateway sessions: a spec refresh from one connection is
    /// immediately visible to every other connection.
    registry: RwLock<SpecRegistry>,
    next_event_id: AtomicU64,
    /// Last execution report seen, for the Phase 6 execution engine.
    last_execution_report: Mutex<Option<WireExecutionReport>>,
}

impl Normalizer {
    pub fn new(registry: SpecRegistry) -> Self {
        Self {
            registry: RwLock::new(registry),
            next_event_id: AtomicU64::new(1),
            last_execution_report: Mutex::new(None),
        }
    }

    pub fn registry(&self) -> std::sync::RwLockReadGuard<'_, SpecRegistry> {
        self.registry.read().unwrap_or_else(|p| p.into_inner())
    }

    /// Register or refresh a broker contract specification.
    pub fn insert_spec(&self, spec: InstrumentSpec) {
        self.registry
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(spec);
    }

    pub fn last_execution_report(&self) -> Option<WireExecutionReport> {
        self.last_execution_report
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Build (or refresh) an instrument spec from a broker report.
    pub fn spec_from_wire(
        &self,
        wire: &WireSpec,
        captured_ns: i64,
    ) -> Result<InstrumentSpec, NormalizeError> {
        let symbol = Symbol::new(&wire.symbol)
            .map_err(|_| NormalizeError::WrongSymbol(wire.symbol.clone()))?;
        let dec = |field: &'static str, value: &str| -> Result<Decimal, NormalizeError> {
            if value.trim().is_empty() {
                return Err(NormalizeError::EmptyField { field });
            }
            Decimal::from_str_exact(value.trim()).map_err(|source| {
                NormalizeError::InvalidQuantity {
                    field,
                    value: value.to_string(),
                    source,
                }
            })
        };

        let tick_size = dec("tick_size", &wire.tick_size)?;
        let scale = PriceScale::new(tick_size, wire.digits.clamp(0, 12) as u8)
            .map_err(|e| NormalizeError::InvalidBookLevel(e.to_string()))?;
        let captured = if wire.captured_time_ns > 0 {
            wire.captured_time_ns
        } else {
            captured_ns
        };

        let spec = InstrumentSpec::new(
            symbol,
            wire.description.clone(),
            scale,
            dec("contract_size", &wire.contract_size)?,
            dec("tick_value", &wire.tick_value)?,
            dec("min_volume", &wire.min_volume)?,
            dec("max_volume", &wire.max_volume)?,
            dec("volume_step", &wire.volume_step)?,
            wire.account_currency.clone(),
            wire.depth_available,
            // Per-instrument ceilings are configuration, not broker data; the
            // caller applies them when it registers the spec.
            40,
            20,
            wire.broker.clone(),
            captured,
        )?;
        Ok(spec)
    }

    /// Look up a spec, cloning it out of the registry so that the read lock is
    /// never held across an `await` in the caller.
    pub fn spec_for(&self, symbol: &str) -> Result<InstrumentSpec, NormalizeError> {
        let symbol =
            Symbol::new(symbol).map_err(|_| NormalizeError::UnknownSymbol(symbol.to_string()))?;
        self.registry()
            .get(&symbol)
            .cloned()
            .ok_or_else(|| NormalizeError::UnknownSymbol(symbol.to_string()))
    }

    fn next_id(&self) -> EventId {
        EventId(self.next_event_id.fetch_add(1, Ordering::Relaxed))
    }

    /// Normalise a `quote` message.
    pub fn quote_from(&self, msg: &ClientMsg) -> Result<MarketEvent, NormalizeError> {
        let (symbol_raw, bid, ask, last, bid_size, ask_size, tick_volume, source_time_ns, seq) =
            match msg {
                ClientMsg::Quote {
                    symbol,
                    bid,
                    ask,
                    last,
                    bid_volume,
                    ask_volume,
                    tick_volume,
                    source_time_ns,
                    seq,
                    ..
                } => (
                    symbol,
                    bid,
                    ask,
                    last,
                    bid_volume,
                    ask_volume,
                    *tick_volume,
                    *source_time_ns,
                    *seq,
                ),
                other => {
                    return Err(NormalizeError::WrongMessage {
                        expected: "quote",
                        got: other.msg_type(),
                    })
                }
            };

        let spec = self.spec_for(symbol_raw)?;
        let scale = spec.scale;
        let price = |field: &'static str, value: &str| -> Result<PriceTicks, NormalizeError> {
            scale
                .to_ticks(Decimal::from_str_exact(value.trim()).map_err(|_source| {
                    NormalizeError::InvalidPrice {
                        field,
                        value: value.to_string(),
                        source: quant_domain::PriceError::NonFinite,
                    }
                })?)
                .map_err(|source| NormalizeError::InvalidPrice {
                    field,
                    value: value.to_string(),
                    source,
                })
        };
        let qty = |field: &'static str,
                   value: &Option<String>|
         -> Result<Option<Decimal>, NormalizeError> {
            value
                .as_ref()
                .map(|v| {
                    Decimal::from_str_exact(v.trim()).map_err(|source| {
                        NormalizeError::InvalidQuantity {
                            field,
                            value: v.clone(),
                            source,
                        }
                    })
                })
                .transpose()
        };

        let quote = Quote {
            bid: price("bid", bid)?,
            ask: price("ask", ask)?,
            last: match last {
                Some(l) => Some(price("last", l)?),
                None => None,
            },
            bid_size: qty("bid_volume", bid_size)?,
            ask_size: qty("ask_volume", ask_size)?,
            tick_volume,
        };
        quote.validate()?;

        Ok(MarketEvent {
            event_id: self.next_id(),
            symbol: spec.symbol.clone(),
            source: FeedSource::mt5(),
            source_time_ns,
            receive_time_ns: now_wall_ns(),
            receive_monotonic_ns: now_monotonic_ns(),
            sequence: seq,
            payload: MarketPayload::Quote(quote),
        })
    }

    /// Normalise a `book_snapshot` message, including its availability status.
    pub fn book_from(&self, msg: &ClientMsg) -> Result<MarketEvent, NormalizeError> {
        let snap = match msg {
            ClientMsg::BookSnapshot { snapshot, .. } => snapshot,
            other => {
                return Err(NormalizeError::WrongMessage {
                    expected: "book_snapshot",
                    got: other.msg_type(),
                })
            }
        };
        let spec = self.spec_for(&snap.symbol)?;
        let status = BookStatus::parse(&snap.status)
            .ok_or_else(|| NormalizeError::UnknownBookStatus(snap.status.clone()))?;

        let mut bids = Vec::new();
        let mut asks = Vec::new();
        if status == BookStatus::Available {
            for level in &snap.levels {
                let px = Decimal::from_str_exact(level.price.trim()).map_err(|_| {
                    NormalizeError::InvalidPrice {
                        field: "book price",
                        value: level.price.clone(),
                        source: quant_domain::PriceError::NonFinite,
                    }
                })?;
                let price =
                    spec.scale
                        .to_ticks(px)
                        .map_err(|source| NormalizeError::InvalidPrice {
                            field: "book price",
                            value: level.price.clone(),
                            source,
                        })?;
                let quantity =
                    Decimal::from_str_exact(level.quantity.trim()).map_err(|source| {
                        NormalizeError::InvalidQuantity {
                            field: "book quantity",
                            value: level.quantity.clone(),
                            source,
                        }
                    })?;
                if quantity < Decimal::ZERO {
                    return Err(NormalizeError::InvalidBookLevel(format!(
                        "negative quantity {} at level {}",
                        quantity, level.level
                    )));
                }
                let entry = BookLevel { price, quantity };
                match level.side {
                    0 => bids.push(entry),
                    1 => asks.push(entry),
                    other => {
                        return Err(NormalizeError::InvalidBookLevel(format!(
                            "unknown side {other}"
                        )))
                    }
                }
            }
            bids.sort_by_key(|a| std::cmp::Reverse(a.price));
            asks.sort_by_key(|a| a.price);
        }

        let snapshot = BookSnapshot {
            symbol: spec.symbol.clone(),
            status,
            snapshot_id: snap.snapshot_id,
            sequence: snap.seq,
            source_time_ns: snap.source_time_ns,
            bids,
            asks,
        };
        if status == BookStatus::Available {
            snapshot.validate()?;
        }

        Ok(MarketEvent {
            event_id: self.next_id(),
            symbol: spec.symbol.clone(),
            source: FeedSource::mt5(),
            source_time_ns: snap.source_time_ns,
            receive_time_ns: now_wall_ns(),
            receive_monotonic_ns: now_monotonic_ns(),
            sequence: snap.seq,
            payload: MarketPayload::BookSnapshot(snapshot),
        })
    }

    /// Normalise an explicit "depth is unavailable" report.
    pub fn book_unavailable_from(&self, msg: &ClientMsg) -> Result<MarketEvent, NormalizeError> {
        let (symbol_raw, reason, source_time_ns) = match msg {
            ClientMsg::BookUnavailable {
                symbol,
                reason,
                source_time_ns,
                ..
            } => (symbol, reason, *source_time_ns),
            other => {
                return Err(NormalizeError::WrongMessage {
                    expected: "book_unavailable",
                    got: other.msg_type(),
                })
            }
        };
        let spec = self.spec_for(symbol_raw)?;
        Ok(MarketEvent {
            event_id: self.next_id(),
            symbol: spec.symbol.clone(),
            source: FeedSource::mt5(),
            source_time_ns,
            receive_time_ns: now_wall_ns(),
            receive_monotonic_ns: now_monotonic_ns(),
            sequence: None,
            payload: MarketPayload::BookUnavailable {
                reason: reason.clone(),
            },
        })
    }

    /// Record an execution report for the audit trail (Phase 6 wires it up).
    pub fn record_execution_report(
        &self,
        msg: &ClientMsg,
    ) -> Result<WireExecutionReport, NormalizeError> {
        match msg {
            ClientMsg::ExecutionReport { report, .. } => {
                let mut slot = self
                    .last_execution_report
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                *slot = Some(report.clone());
                Ok(report.clone())
            }
            other => Err(NormalizeError::WrongMessage {
                expected: "execution_report",
                got: other.msg_type(),
            }),
        }
    }
}

/// Wire trade helper: the EA does not currently send prints, but the domain
/// supports them and the backtester will use them.
pub fn trade_from_parts(
    symbol: Symbol,
    price: PriceTicks,
    volume: Option<Decimal>,
    tick_volume: Option<u64>,
    aggressor: Aggressor,
    source_time_ns: i64,
    sequence: Option<u64>,
) -> MarketEvent {
    MarketEvent {
        event_id: EventId(0),
        symbol,
        source: FeedSource::mt5(),
        source_time_ns,
        receive_time_ns: now_wall_ns(),
        receive_monotonic_ns: now_monotonic_ns(),
        sequence,
        payload: MarketPayload::Trade(Trade {
            price,
            volume,
            tick_volume,
            aggressor,
        }),
    }
}

/// Convenience used by tests and the simulated gateway.
pub fn dev_spec(symbol: &str, tick_size: &str, digits: u8) -> InstrumentSpec {
    InstrumentSpec::new(
        Symbol::new(symbol).unwrap(),
        String::new(),
        PriceScale::new(Decimal::from_str_exact(tick_size).unwrap(), digits).unwrap(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use quant_mt5_gateway::wire::{WireBookSnapshot, WireLevel};

    fn normalizer() -> Normalizer {
        let mut registry = SpecRegistry::new();
        registry.insert(dev_spec("EURUSD", "0.00001", 5));
        Normalizer::new(registry)
    }

    fn quote_msg(bid: &str, ask: &str) -> ClientMsg {
        ClientMsg::Quote {
            schema_version: 1,
            symbol: "EURUSD".to_string(),
            bid: bid.to_string(),
            ask: ask.to_string(),
            last: None,
            bid_volume: None,
            ask_volume: None,
            tick_volume: Some(2),
            source_time_ns: 1_795_780_000_000_000_000,
            seq: Some(1),
        }
    }

    #[test]
    fn quote_becomes_ticks() {
        let n = normalizer();
        let ev = n.quote_from(&quote_msg("1.08500", "1.08502")).unwrap();
        match ev.payload {
            MarketPayload::Quote(q) => {
                assert_eq!(q.bid, PriceTicks(108_500));
                assert_eq!(q.ask, PriceTicks(108_502));
                assert_eq!(q.spread_ticks(), 2);
            }
            other => panic!("unexpected payload {other:?}"),
        }
        assert_eq!(ev.event_id, EventId(1));
    }

    #[test]
    fn event_ids_are_monotonic() {
        let n = normalizer();
        let a = n.quote_from(&quote_msg("1.08500", "1.08502")).unwrap();
        let b = n.quote_from(&quote_msg("1.08501", "1.08503")).unwrap();
        assert!(b.event_id.0 > a.event_id.0);
    }

    #[test]
    fn crossed_quote_is_rejected_at_the_boundary() {
        let n = normalizer();
        let err = n.quote_from(&quote_msg("1.08502", "1.08500")).unwrap_err();
        assert!(matches!(err, NormalizeError::InvalidQuote(_)), "{err}");
    }

    #[test]
    fn unknown_symbol_is_refused() {
        let n = normalizer();
        let mut msg = quote_msg("1.08500", "1.08502");
        if let ClientMsg::Quote { symbol, .. } = &mut msg {
            *symbol = "AUDCAD".to_string();
        }
        assert!(matches!(
            n.quote_from(&msg),
            Err(NormalizeError::UnknownSymbol(_))
        ));
    }

    #[test]
    fn sub_tick_price_is_refused() {
        let n = normalizer();
        let err = n
            .quote_from(&quote_msg("1.085001", "1.085011"))
            .unwrap_err();
        assert!(matches!(err, NormalizeError::InvalidPrice { .. }), "{err}");
    }

    #[test]
    fn book_snapshot_orders_levels_and_reports_status() {
        let n = normalizer();
        let msg = ClientMsg::BookSnapshot {
            schema_version: 1,
            snapshot: WireBookSnapshot {
                symbol: "EURUSD".into(),
                status: "AVAILABLE".into(),
                snapshot_id: 5,
                seq: Some(2),
                source_time_ns: 100,
                levels: vec![
                    WireLevel {
                        side: 0,
                        level: 0,
                        price: "1.08500".into(),
                        quantity: "3".into(),
                    },
                    WireLevel {
                        side: 1,
                        level: 0,
                        price: "1.08502".into(),
                        quantity: "4".into(),
                    },
                    WireLevel {
                        side: 0,
                        level: 1,
                        price: "1.08499".into(),
                        quantity: "2".into(),
                    },
                ],
            },
        };
        let ev = n.book_from(&msg).unwrap();
        match ev.payload {
            MarketPayload::BookSnapshot(b) => {
                assert_eq!(b.status, BookStatus::Available);
                assert_eq!(b.bids.len(), 2);
                assert_eq!(b.bids[0].price, PriceTicks(108_500));
                assert_eq!(b.asks[0].price, PriceTicks(108_502));
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn unavailable_book_carries_no_levels() {
        let n = normalizer();
        let msg = ClientMsg::BookUnavailable {
            schema_version: 1,
            symbol: "EURUSD".into(),
            reason: "broker_depth_not_supported".into(),
            source_time_ns: 1,
        };
        let ev = n.book_unavailable_from(&msg).unwrap();
        assert!(matches!(ev.payload, MarketPayload::BookUnavailable { .. }));
    }

    #[test]
    fn spec_from_wire_uses_broker_values() {
        let n = normalizer();
        let wire = WireSpec {
            symbol: "XAUUSD".into(),
            digits: 2,
            point: "0.01".into(),
            tick_size: "0.01".into(),
            contract_size: "100".into(),
            tick_value: "1.00".into(),
            min_volume: "0.01".into(),
            max_volume: "50".into(),
            volume_step: "0.01".into(),
            account_currency: "USD".into(),
            depth_available: true,
            broker: "demo".into(),
            description: "Gold".into(),
            captured_time_ns: 42,
        };
        let spec = n.spec_from_wire(&wire, 0).unwrap();
        assert_eq!(spec.symbol.as_str(), "XAUUSD");
        assert_eq!(spec.contract_size, Decimal::from(100));
        assert_eq!(spec.tick_value, Decimal::ONE);
        assert!(spec.depth_available);
        assert_eq!(spec.captured_time_ns, 42);
    }

    #[test]
    fn spec_with_zero_tick_value_is_refused() {
        let n = normalizer();
        let wire = WireSpec {
            symbol: "EURUSD".into(),
            digits: 5,
            point: "0.00001".into(),
            tick_size: "0.00001".into(),
            contract_size: "100000".into(),
            tick_value: "0".into(),
            min_volume: "0.01".into(),
            max_volume: "50".into(),
            volume_step: "0.01".into(),
            account_currency: "USD".into(),
            depth_available: false,
            broker: "demo".into(),
            description: String::new(),
            captured_time_ns: 0,
        };
        assert!(matches!(
            n.spec_from_wire(&wire, 0),
            Err(NormalizeError::InvalidSpec(_))
        ));
    }
}
