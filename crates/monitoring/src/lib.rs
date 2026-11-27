//! Operational health and feed metrics.
//!
//! Metric names follow PRD §20.1 (`feed_connected`, `quote_age_ms`,
//! `event_sequence_gaps`, ...). Values are plain atomics: monitoring must never
//! be able to block ingestion.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicU8, Ordering};
use std::sync::RwLock;

use serde::{Deserialize, Serialize};

use quant_common::time::{now_wall_ns, wall_ns_to_rfc3339};
use quant_domain::market::BookStatus;

fn book_status_code(status: BookStatus) -> u8 {
    match status {
        BookStatus::Unavailable => 0,
        BookStatus::Available => 1,
        BookStatus::Stale => 2,
        BookStatus::Incomplete => 3,
        BookStatus::Recovering => 4,
    }
}

fn book_status_from_code(code: u8) -> BookStatus {
    match code {
        1 => BookStatus::Available,
        2 => BookStatus::Stale,
        3 => BookStatus::Incomplete,
        4 => BookStatus::Recovering,
        _ => BookStatus::Unavailable,
    }
}

#[derive(Debug)]
struct InstrumentHealth {
    symbol: String,
    depth_supported: bool,
    last_quote_ticks_ns: AtomicI64,
    last_book_ticks_ns: AtomicI64,
    quotes: AtomicU64,
    books: AtomicU64,
    rejected: AtomicU64,
    spread_ticks: AtomicI64,
    bid_ticks: AtomicI64,
    ask_ticks: AtomicI64,
    book_status: AtomicU8,
}

impl InstrumentHealth {
    fn new(symbol: &str, depth_supported: bool) -> Self {
        Self {
            symbol: symbol.to_string(),
            depth_supported,
            last_quote_ticks_ns: AtomicI64::new(0),
            last_book_ticks_ns: AtomicI64::new(0),
            quotes: AtomicU64::new(0),
            books: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            spread_ticks: AtomicI64::new(0),
            bid_ticks: AtomicI64::new(0),
            ask_ticks: AtomicI64::new(0),
            book_status: AtomicU8::new(book_status_code(BookStatus::Unavailable)),
        }
    }

    fn snapshot(&self, now_ns: i64) -> InstrumentHealthSnapshot {
        let last_quote = self.last_quote_ticks_ns.load(Ordering::Relaxed);
        let last_book = self.last_book_ticks_ns.load(Ordering::Relaxed);
        let status = book_status_from_code(self.book_status.load(Ordering::Relaxed));
        InstrumentHealthSnapshot {
            symbol: self.symbol.clone(),
            quotes: self.quotes.load(Ordering::Relaxed),
            books: self.books.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            quote_age_ms: if last_quote > 0 {
                (now_ns - last_quote) / 1_000_000
            } else {
                -1
            },
            book_age_ms: if last_book > 0 {
                (now_ns - last_book) / 1_000_000
            } else {
                -1
            },
            spread_ticks: self.spread_ticks.load(Ordering::Relaxed),
            bid_ticks: self.bid_ticks.load(Ordering::Relaxed),
            ask_ticks: self.ask_ticks.load(Ordering::Relaxed),
            book_status: status.as_str().to_string(),
            depth_supported: self.depth_supported,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstrumentHealthSnapshot {
    pub symbol: String,
    pub quotes: u64,
    pub books: u64,
    pub rejected: u64,
    /// Age of the newest quote in milliseconds; -1 when nothing was received.
    pub quote_age_ms: i64,
    pub book_age_ms: i64,
    pub spread_ticks: i64,
    pub bid_ticks: i64,
    pub ask_ticks: i64,
    pub book_status: String,
    pub depth_supported: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionStats {
    pub active: u64,
    pub total: u64,
    pub auth_failures: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventStats {
    pub received: u64,
    pub accepted: u64,
    pub rejected: u64,
    pub recorded: u64,
    pub sink_errors: u64,
    pub sequence_gaps: u64,
    pub duplicates: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthSnapshot {
    /// "ok", "degraded" or "down".
    pub status: String,
    pub started_at: String,
    pub uptime_seconds: u64,
    pub instruments: Vec<InstrumentHealthSnapshot>,
    pub sessions: SessionStats,
    pub events: EventStats,
    pub sink: String,
    pub codec: String,
    pub schema_version: u32,
}

pub struct HealthRegistry {
    started_ns: i64,
    codec: RwLock<String>,
    sink: RwLock<String>,
    instruments: RwLock<BTreeMap<String, InstrumentHealth>>,
    sessions_active: AtomicI64,
    sessions_total: AtomicU64,
    auth_failures: AtomicU64,
    events_received: AtomicU64,
    events_accepted: AtomicU64,
    events_rejected: AtomicU64,
    events_recorded: AtomicU64,
    sink_errors: AtomicU64,
    sequence_gaps: AtomicU64,
    duplicates: AtomicU64,
    stale_quote_ms: i64,
}

impl HealthRegistry {
    pub fn new(stale_quote_ms: i64) -> Self {
        Self {
            started_ns: now_wall_ns(),
            codec: RwLock::new("unknown".to_string()),
            sink: RwLock::new("unknown".to_string()),
            instruments: RwLock::new(BTreeMap::new()),
            sessions_active: AtomicI64::new(0),
            sessions_total: AtomicU64::new(0),
            auth_failures: AtomicU64::new(0),
            events_received: AtomicU64::new(0),
            events_accepted: AtomicU64::new(0),
            events_rejected: AtomicU64::new(0),
            events_recorded: AtomicU64::new(0),
            sink_errors: AtomicU64::new(0),
            sequence_gaps: AtomicU64::new(0),
            duplicates: AtomicU64::new(0),
            stale_quote_ms,
        }
    }

    pub fn set_environment(&self, codec: &str, sink: &str) {
        *self.codec.write().unwrap_or_else(|p| p.into_inner()) = codec.to_string();
        *self.sink.write().unwrap_or_else(|p| p.into_inner()) = sink.to_string();
    }

    pub fn register_instrument(&self, symbol: &str, depth_supported: bool) {
        let mut map = self.instruments.write().unwrap_or_else(|p| p.into_inner());
        map.entry(symbol.to_string())
            .or_insert_with(|| InstrumentHealth::new(symbol, depth_supported));
    }

    pub fn on_quote(
        &self,
        symbol: &str,
        bid_ticks: i64,
        ask_ticks: i64,
        source_time_ns: i64,
        accepted: bool,
    ) {
        let map = self.instruments.read().unwrap_or_else(|p| p.into_inner());
        if let Some(i) = map.get(symbol) {
            i.quotes.fetch_add(1, Ordering::Relaxed);
            if !accepted {
                i.rejected.fetch_add(1, Ordering::Relaxed);
            }
            i.last_quote_ticks_ns
                .store(source_time_ns, Ordering::Relaxed);
            i.spread_ticks
                .store(ask_ticks - bid_ticks, Ordering::Relaxed);
            i.bid_ticks.store(bid_ticks, Ordering::Relaxed);
            i.ask_ticks.store(ask_ticks, Ordering::Relaxed);
        }
    }

    pub fn on_book(&self, symbol: &str, status: BookStatus, source_time_ns: i64) {
        let map = self.instruments.read().unwrap_or_else(|p| p.into_inner());
        if let Some(i) = map.get(symbol) {
            i.books.fetch_add(1, Ordering::Relaxed);
            i.last_book_ticks_ns
                .store(source_time_ns, Ordering::Relaxed);
            i.book_status
                .store(book_status_code(status), Ordering::Relaxed);
        }
    }

    pub fn on_session_open(&self) {
        self.sessions_active.fetch_add(1, Ordering::Relaxed);
        self.sessions_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn on_session_close(&self) {
        self.sessions_active.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn on_auth_failure(&self) {
        self.auth_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub fn on_ingest(
        &self,
        accepted: bool,
        recorded: bool,
        sink_error: bool,
        sequence_gap: bool,
        duplicate: bool,
    ) {
        self.events_received.fetch_add(1, Ordering::Relaxed);
        if accepted {
            self.events_accepted.fetch_add(1, Ordering::Relaxed);
        } else {
            self.events_rejected.fetch_add(1, Ordering::Relaxed);
        }
        if recorded {
            self.events_recorded.fetch_add(1, Ordering::Relaxed);
        }
        if sink_error {
            self.sink_errors.fetch_add(1, Ordering::Relaxed);
        }
        if sequence_gap {
            self.sequence_gaps.fetch_add(1, Ordering::Relaxed);
        }
        if duplicate {
            self.duplicates.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn snapshot(&self) -> HealthSnapshot {
        let now = now_wall_ns();
        let instruments: Vec<InstrumentHealthSnapshot> = {
            let map = self.instruments.read().unwrap_or_else(|p| p.into_inner());
            map.values().map(|i| i.snapshot(now)).collect()
        };
        let active = self.sessions_active.load(Ordering::Relaxed).max(0) as u64;

        let feeding = instruments
            .iter()
            .any(|i| i.quote_age_ms >= 0 && i.quote_age_ms <= self.stale_quote_ms);
        let status = if active == 0 {
            "down"
        } else if !feeding || self.sink_errors.load(Ordering::Relaxed) > 0 {
            "degraded"
        } else {
            "ok"
        };

        HealthSnapshot {
            status: status.to_string(),
            started_at: wall_ns_to_rfc3339(self.started_ns),
            uptime_seconds: ((now - self.started_ns) / 1_000_000_000).max(0) as u64,
            instruments,
            sessions: SessionStats {
                active,
                total: self.sessions_total.load(Ordering::Relaxed),
                auth_failures: self.auth_failures.load(Ordering::Relaxed),
            },
            events: EventStats {
                received: self.events_received.load(Ordering::Relaxed),
                accepted: self.events_accepted.load(Ordering::Relaxed),
                rejected: self.events_rejected.load(Ordering::Relaxed),
                recorded: self.events_recorded.load(Ordering::Relaxed),
                sink_errors: self.sink_errors.load(Ordering::Relaxed),
                sequence_gaps: self.sequence_gaps.load(Ordering::Relaxed),
                duplicates: self.duplicates.load(Ordering::Relaxed),
            },
            sink: self.sink.read().unwrap_or_else(|p| p.into_inner()).clone(),
            codec: self.codec.read().unwrap_or_else(|p| p.into_inner()).clone(),
            schema_version: 1,
        }
    }

    /// Prometheus text exposition (PRD §20.1 names).
    pub fn render_prometheus(&self) -> String {
        let s = self.snapshot();
        let mut out = String::with_capacity(2048);
        out.push_str(
            "# HELP quant_feed_connected Whether at least one gateway session is active.\n",
        );
        out.push_str("# TYPE quant_feed_connected gauge\n");
        out.push_str(&format!(
            "quant_feed_connected {}\n",
            if s.sessions.active > 0 { 1 } else { 0 }
        ));
        out.push_str("# TYPE quant_session_active gauge\n");
        out.push_str(&format!("quant_session_active {}\n", s.sessions.active));
        out.push_str("# TYPE quant_session_auth_failures_total counter\n");
        out.push_str(&format!(
            "quant_session_auth_failures_total {}\n",
            s.sessions.auth_failures
        ));
        for (name, value) in [
            ("quant_events_received_total", s.events.received),
            ("quant_events_accepted_total", s.events.accepted),
            ("quant_events_rejected_total", s.events.rejected),
            ("quant_events_recorded_total", s.events.recorded),
            ("quant_sink_errors_total", s.events.sink_errors),
            ("quant_event_sequence_gaps_total", s.events.sequence_gaps),
            ("quant_event_duplicates_total", s.events.duplicates),
        ] {
            out.push_str(&format!("# TYPE {name} counter\n{name} {value}\n"));
        }
        out.push_str("# TYPE quant_quote_age_ms gauge\n");
        for i in &s.instruments {
            out.push_str(&format!(
                "quant_quote_age_ms{{symbol=\"{}\"}} {}\n",
                i.symbol, i.quote_age_ms
            ));
        }
        out.push_str("# TYPE quant_book_age_ms gauge\n");
        for i in &s.instruments {
            out.push_str(&format!(
                "quant_book_age_ms{{symbol=\"{}\"}} {}\n",
                i.symbol, i.book_age_ms
            ));
        }
        out.push_str("# TYPE quant_spread_ticks gauge\n");
        for i in &s.instruments {
            out.push_str(&format!(
                "quant_spread_ticks{{symbol=\"{}\"}} {}\n",
                i.symbol, i.spread_ticks
            ));
        }
        out.push_str("# TYPE quant_ingestion_events gauge\n");
        for i in &s.instruments {
            out.push_str(&format!(
                "quant_ingestion_events{{symbol=\"{}\",kind=\"quote\"}} {}\n",
                i.symbol, i.quotes
            ));
            out.push_str(&format!(
                "quant_ingestion_events{{symbol=\"{}\",kind=\"book\"}} {}\n",
                i.symbol, i.books
            ));
        }
        out
    }

    /// Alerts derived from the snapshot (PRD §20.4), as stable codes.
    pub fn alerts(&self) -> Vec<String> {
        let s = self.snapshot();
        let mut alerts = Vec::new();
        if s.sessions.active == 0 {
            alerts.push("MT5_DISCONNECTED".to_string());
        }
        if s.events.sink_errors > 0 {
            alerts.push("RECORDING_ERROR".to_string());
        }
        for i in &s.instruments {
            if i.quote_age_ms < 0 {
                alerts.push(format!("NO_QUOTE:{}", i.symbol));
            } else if i.quote_age_ms > self.stale_quote_ms {
                alerts.push(format!("STALE_QUOTE:{}", i.symbol));
            }
            if i.depth_supported && i.book_status != "AVAILABLE" {
                alerts.push(format!("DEPTH_{}:{}", i.book_status, i.symbol));
            }
        }
        alerts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_registry_reports_down() {
        let h = HealthRegistry::new(2_000);
        h.register_instrument("EURUSD", false);
        let s = h.snapshot();
        assert_eq!(s.status, "down");
        assert!(h.alerts().contains(&"MT5_DISCONNECTED".to_string()));
    }

    #[test]
    fn fresh_quote_with_session_is_healthy() {
        let h = HealthRegistry::new(2_000);
        h.register_instrument("EURUSD", false);
        h.on_session_open();
        h.on_ingest(true, true, false, false, false);
        h.on_quote("EURUSD", 108_500, 108_502, now_wall_ns(), true);
        let s = h.snapshot();
        assert_eq!(s.status, "ok");
        assert_eq!(s.instruments[0].spread_ticks, 2);
        assert!(s.instruments[0].quote_age_ms.abs() < 1_000);
    }

    #[test]
    fn stale_feed_degrades() {
        let h = HealthRegistry::new(2_000);
        h.register_instrument("EURUSD", false);
        h.on_session_open();
        h.on_quote("EURUSD", 1, 2, now_wall_ns() - 10_000_000_000, true);
        assert_eq!(h.snapshot().status, "degraded");
        assert!(h
            .alerts()
            .iter()
            .any(|a| a.starts_with("STALE_QUOTE:EURUSD")));
    }

    #[test]
    fn depth_alert_only_when_the_broker_supports_depth() {
        let h = HealthRegistry::new(2_000);
        h.register_instrument("XAUUSD", true);
        h.register_instrument("EURUSD", false);
        h.on_session_open();
        let alerts = h.alerts();
        assert!(alerts
            .iter()
            .any(|a| a.starts_with("DEPTH_") && a.ends_with("XAUUSD")));
        assert!(!alerts
            .iter()
            .any(|a| a.ends_with("EURUSD") && a.starts_with("DEPTH_")));
    }

    #[test]
    fn prometheus_output_contains_documented_metric_names() {
        let h = HealthRegistry::new(2_000);
        h.register_instrument("EURUSD", false);
        h.on_session_open();
        h.on_quote("EURUSD", 108_500, 108_502, now_wall_ns(), true);
        let text = h.render_prometheus();
        for name in [
            "quant_feed_connected",
            "quant_quote_age_ms",
            "quant_event_sequence_gaps_total",
            "quant_spread_ticks",
        ] {
            assert!(text.contains(name), "missing {name}");
        }
    }
}
