//! The ingestion pipeline.
//!
//! Fixed order, no shortcuts:
//! 1. quality validation against the instrument's own limits,
//! 2. per-stream sequence tracking,
//! 3. append to the authoritative recording,
//! 4. only then publish to derived consumers.
//!
//! A sink failure means the event is *not* published: if it is not durable, no
//! derived value may be built from it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use quant_common::time::now_wall_ns;
use quant_domain::market::{MarketEvent, MarketPayload};
use quant_domain::InstrumentSpec;
use quant_event_bus::EventBus;

use crate::ports::{EventSink, SinkError};
use crate::quality::{QualityFlag, QualityPolicy, QualityVerdict};
use crate::record::RecordedEvent;
use crate::sequence::{SequenceTracker, SequenceVerdict};

#[derive(Debug, Clone, PartialEq)]
pub struct IngestOutcome {
    pub event_id: u64,
    pub accepted: bool,
    pub recorded: bool,
    pub flags: Vec<QualityFlag>,
    pub sequence: SequenceVerdict,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct IngestStatsSnapshot {
    pub received: u64,
    pub accepted: u64,
    pub rejected: u64,
    pub recorded: u64,
    pub sink_errors: u64,
    pub sequence_gaps: u64,
    pub duplicates: u64,
}

#[derive(Debug, Default)]
struct Counters {
    received: AtomicU64,
    accepted: AtomicU64,
    rejected: AtomicU64,
    recorded: AtomicU64,
    sink_errors: AtomicU64,
    sequence_gaps: AtomicU64,
    duplicates: AtomicU64,
}

pub struct IngestionPipeline {
    account_alias: String,
    sink: Arc<dyn EventSink>,
    bus: Option<EventBus>,
    policy: QualityPolicy,
    sequencer: Mutex<SequenceTracker>,
    counters: Counters,
}

impl IngestionPipeline {
    pub fn new(
        account_alias: impl Into<String>,
        sink: Arc<dyn EventSink>,
        bus: Option<EventBus>,
        policy: QualityPolicy,
        reorder_window: u64,
    ) -> Self {
        Self {
            account_alias: account_alias.into(),
            sink,
            bus,
            policy,
            sequencer: Mutex::new(SequenceTracker::new(reorder_window)),
            counters: Counters::default(),
        }
    }

    pub fn sink(&self) -> &Arc<dyn EventSink> {
        &self.sink
    }

    pub fn policy(&self) -> &QualityPolicy {
        &self.policy
    }

    /// Process one normalised event against the current wall clock.
    pub async fn handle(&self, event: MarketEvent, spec: &InstrumentSpec) -> IngestOutcome {
        self.handle_at(event, spec, now_wall_ns()).await
    }

    /// Process one event as if it were observed at `now_wall_ns`.
    ///
    /// Replay uses this so that staleness is judged against the clock the event
    /// was received on, not the wall clock of the replay. Otherwise replaying an
    /// hour-old recording would mark every quote stale and prove nothing.
    pub async fn handle_at(
        &self,
        event: MarketEvent,
        spec: &InstrumentSpec,
        now_wall_ns: i64,
    ) -> IngestOutcome {
        self.counters.received.fetch_add(1, Ordering::Relaxed);

        let verdict = self.policy.evaluate(&event, spec, now_wall_ns);

        let stream = stream_kind(&event.payload);
        let seq_verdict = {
            let mut seq = self
                .sequencer
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            seq.observe(event.symbol.as_str(), stream, event.sequence)
        };

        let mut flags = verdict.flags.clone();
        let mut accepted = verdict.accepted;
        match seq_verdict {
            SequenceVerdict::Gap { .. } => {
                flags.push(QualityFlag::SequenceGap);
                self.counters.sequence_gaps.fetch_add(1, Ordering::Relaxed);
            }
            SequenceVerdict::OutOfOrder { .. } => {
                flags.push(QualityFlag::OutOfOrder);
            }
            SequenceVerdict::Duplicate { .. } => {
                flags.push(QualityFlag::DuplicateSequence);
                self.counters.duplicates.fetch_add(1, Ordering::Relaxed);
                // A duplicate carries no new information and must not move state.
                accepted = false;
            }
            _ => {}
        }

        let final_verdict = QualityVerdict {
            accepted,
            flags: flags.clone(),
            spread_ticks: verdict.spread_ticks,
            source_age_ms: verdict.source_age_ms,
        };

        let record = RecordedEvent::from_event(
            &event,
            &self.account_alias,
            &final_verdict,
            &spec.scale,
        );

        let recorded = match self.sink.append(std::slice::from_ref(&record)).await {
            Ok(()) => {
                self.counters.recorded.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(err) => {
                self.counters.sink_errors.fetch_add(1, Ordering::Relaxed);
                tracing::error!(
                    error = %err,
                    event_id = event.event_id.0,
                    symbol = %event.symbol,
                    "failed to record market event"
                );
                false
            }
        };

        if accepted {
            self.counters.accepted.fetch_add(1, Ordering::Relaxed);
        } else {
            self.counters.rejected.fetch_add(1, Ordering::Relaxed);
        }

        // Publish only what is durable *and* usable.
        if accepted && recorded {
            if let Some(bus) = &self.bus {
                bus.publish(event);
            }
        }

        IngestOutcome {
            event_id: record.event_id,
            accepted,
            recorded,
            flags,
            sequence: seq_verdict,
        }
    }

    pub async fn flush(&self) -> Result<(), SinkError> {
        self.sink.flush().await
    }

    pub fn stats(&self) -> IngestStatsSnapshot {
        IngestStatsSnapshot {
            received: self.counters.received.load(Ordering::Relaxed),
            accepted: self.counters.accepted.load(Ordering::Relaxed),
            rejected: self.counters.rejected.load(Ordering::Relaxed),
            recorded: self.counters.recorded.load(Ordering::Relaxed),
            sink_errors: self.counters.sink_errors.load(Ordering::Relaxed),
            sequence_gaps: self.counters.sequence_gaps.load(Ordering::Relaxed),
            duplicates: self.counters.duplicates.load(Ordering::Relaxed),
        }
    }

    pub fn stream_state_counts(&self) -> (u64, u64) {
        let seq = self
            .sequencer
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        (seq.total_gaps(), seq.total_duplicates())
    }
}

fn stream_kind(payload: &MarketPayload) -> &'static str {
    match payload {
        MarketPayload::Quote(_) => "quote",
        MarketPayload::BookSnapshot(_) | MarketPayload::BookUnavailable { .. } => "book",
        MarketPayload::Trade(_) => "trade",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ports::NullSink;
    use quant_domain::ids::{EventId, Symbol};
    use quant_domain::market::{FeedSource, Quote};
    use quant_domain::price::{PriceScale, PriceTicks};
    use rust_decimal::Decimal;

    fn spec() -> InstrumentSpec {
        InstrumentSpec::new(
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

    fn event(id: u64, seq: Option<u64>, source_time_ns: i64) -> MarketEvent {
        MarketEvent {
            event_id: EventId(id),
            symbol: Symbol::new("EURUSD").unwrap(),
            source: FeedSource::mt5(),
            source_time_ns,
            receive_time_ns: source_time_ns,
            receive_monotonic_ns: 0,
            sequence: seq,
            payload: MarketPayload::Quote(Quote {
                bid: PriceTicks(108_500),
                ask: PriceTicks(108_502),
                last: None,
                bid_size: None,
                ask_size: None,
                tick_volume: None,
            }),
        }
    }

    #[tokio::test]
    async fn accepted_event_is_recorded_and_published() {
        let bus = EventBus::new(16);
        let mut sub = bus.subscribe();
        let pipeline = IngestionPipeline::new(
            "acct-test",
            Arc::new(NullSink::new()),
            Some(bus),
            QualityPolicy::default(),
            8,
        );
        let now = now_wall_ns();
        let outcome = pipeline.handle(event(1, Some(1), now), &spec()).await;
        assert!(outcome.accepted && outcome.recorded, "{outcome:?}");
        assert_eq!(sub.next().await.unwrap().event_id, EventId(1));
        assert_eq!(pipeline.stats().recorded, 1);
    }

    #[tokio::test]
    async fn stale_event_is_recorded_but_not_published() {
        let bus = EventBus::new(16);
        let mut sub = bus.subscribe();
        let pipeline = IngestionPipeline::new(
            "acct-test",
            Arc::new(NullSink::new()),
            Some(bus),
            QualityPolicy::default(),
            8,
        );
        let old = now_wall_ns() - 10_000_000_000;
        let outcome = pipeline.handle(event(1, Some(1), old), &spec()).await;
        assert!(!outcome.accepted);
        assert!(outcome.recorded, "rejected events must still be archived");
        assert!(matches!(
            sub.try_next(),
            None
        ));
        assert_eq!(pipeline.stats().rejected, 1);
    }

    #[tokio::test]
    async fn duplicate_sequence_number_is_not_accepted() {
        let pipeline = IngestionPipeline::new(
            "acct-test",
            Arc::new(NullSink::new()),
            None,
            QualityPolicy::default(),
            8,
        );
        let now = now_wall_ns();
        pipeline.handle(event(1, Some(1), now), &spec()).await;
        let second = pipeline.handle(event(2, Some(1), now), &spec()).await;
        assert!(!second.accepted);
        assert!(second.flags.contains(&QualityFlag::DuplicateSequence));
        assert_eq!(pipeline.stats().duplicates, 1);
    }

    #[tokio::test]
    async fn sequence_gap_is_flagged_but_accepted() {
        let pipeline = IngestionPipeline::new(
            "acct-test",
            Arc::new(NullSink::new()),
            None,
            QualityPolicy::default(),
            8,
        );
        let now = now_wall_ns();
        pipeline.handle(event(1, Some(1), now), &spec()).await;
        let gap = pipeline.handle(event(2, Some(7), now), &spec()).await;
        assert!(gap.accepted, "a gap is recovered, not silently dropped");
        assert!(gap.flags.contains(&QualityFlag::SequenceGap));
        assert_eq!(pipeline.stats().sequence_gaps, 1);
    }
}
