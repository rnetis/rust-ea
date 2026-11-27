//! In-process fan-out of normalised market events.
//!
//! A bounded broadcast channel: the recorder is the authoritative consumer,
//! derived features subscribe best-effort. A slow subscriber must never apply
//! back-pressure to ingestion, so lag is reported and dropped rather than
//! blocking the feed. No derived series may ever be the source of truth - the
//! append-only recording is.

use tokio::sync::broadcast;

use quant_domain::market::MarketEvent;

/// Capacity is deliberately generous: derived consumers are expected to keep up
/// at tick rates, and a lagging consumer is a bug worth seeing in the metrics.
pub const DEFAULT_CAPACITY: usize = 8_192;

#[derive(Debug, Clone)]
pub struct EventBus {
    tx: broadcast::Sender<MarketEvent>,
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity.max(16));
        Self { tx }
    }

    pub fn with_default_capacity() -> Self {
        Self::new(DEFAULT_CAPACITY)
    }

    /// Publish an event. Returns how many subscribers received it.
    pub fn publish(&self, event: MarketEvent) -> usize {
        self.tx.send(event).unwrap_or(0)
    }

    pub fn subscribe(&self) -> EventSubscriber {
        EventSubscriber {
            rx: self.tx.subscribe(),
        }
    }

    pub fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::with_default_capacity()
    }
}

/// A subscriber handle. `next` returns `None` on lag (with the number of skipped
/// events) so callers can record the gap explicitly.
pub struct EventSubscriber {
    rx: broadcast::Receiver<MarketEvent>,
}

impl EventSubscriber {
    /// Receive the next event, or `Err(skipped)` when the subscriber lagged.
    ///
    /// Recovering from a lag is the caller's decision: the skipped events are
    /// gone, so the caller must treat the next event as the start of a new
    /// contiguous run and record the gap explicitly.
    pub async fn next(&mut self) -> Result<MarketEvent, u64> {
        match self.rx.recv().await {
            Ok(e) => Ok(e),
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                tracing::warn!(skipped, "event subscriber lagged; events were dropped");
                Err(skipped)
            }
            Err(broadcast::error::RecvError::Closed) => {
                // The bus was dropped, so no further event can ever arrive.
                // Park instead of spinning or returning a fabricated event.
                std::future::pending::<()>().await;
                unreachable!("pending() never resolves")
            }
        }
    }

    pub fn try_next(&mut self) -> Option<MarketEvent> {
        match self.rx.try_recv() {
            Ok(e) => Some(e),
            Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                tracing::warn!(skipped, "event subscriber lagged (try_next)");
                None
            }
            Err(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quant_domain::ids::{EventId, Symbol};
    use quant_domain::market::{FeedSource, MarketPayload, Quote};
    use quant_domain::price::PriceTicks;

    fn event(id: u64) -> MarketEvent {
        MarketEvent {
            event_id: EventId(id),
            symbol: Symbol::new("EURUSD").unwrap(),
            source: FeedSource::mt5(),
            source_time_ns: 0,
            receive_time_ns: 0,
            receive_monotonic_ns: 0,
            sequence: Some(id),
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
    async fn published_events_reach_subscribers_in_order() {
        let bus = EventBus::new(64);
        let mut sub = bus.subscribe();
        for i in 1..=3 {
            bus.publish(event(i));
        }
        for i in 1..=3 {
            let e = sub.next().await.expect("in order");
            assert_eq!(e.event_id, EventId(i));
        }
    }

    #[tokio::test]
    async fn publishing_without_subscribers_is_not_an_error() {
        let bus = EventBus::new(64);
        assert_eq!(bus.publish(event(1)), 0);
    }
}
