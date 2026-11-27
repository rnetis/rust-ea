//! Sequence tracking.
//!
//! MT5 does not guarantee sequence numbers on every feed, so `NoSequence` is a
//! normal verdict. When numbers *are* present, gaps, duplicates and out-of-order
//! arrivals are detected per `(symbol, stream)` and reported. Nothing is
//! reordered or invented here: a gap is information for the recovery logic.

use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SequenceVerdict {
    /// First number seen on this stream.
    First,
    /// Exactly the expected next number.
    Ok,
    /// Numbers between `expected` and `got` were never seen.
    Gap {
        expected: u64,
        got: u64,
        missing: u64,
    },
    /// Arrived after a higher number, within the reordering window.
    OutOfOrder { expected: u64, got: u64 },
    /// Number already observed.
    Duplicate { seq: u64 },
    /// The feed supplied no sequence number.
    NoSequence,
}

impl SequenceVerdict {
    pub fn is_problem(self) -> bool {
        matches!(
            self,
            SequenceVerdict::Gap { .. }
                | SequenceVerdict::OutOfOrder { .. }
                | SequenceVerdict::Duplicate { .. }
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            SequenceVerdict::First => "first",
            SequenceVerdict::Ok => "ok",
            SequenceVerdict::Gap { .. } => "gap",
            SequenceVerdict::OutOfOrder { .. } => "out_of_order",
            SequenceVerdict::Duplicate { .. } => "duplicate",
            SequenceVerdict::NoSequence => "no_sequence",
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct StreamState {
    pub last_seq: Option<u64>,
    seen: BTreeSet<u64>,
    pub gaps: u64,
    pub duplicates: u64,
    pub out_of_order: u64,
    pub highest: u64,
}

impl StreamState {
    fn remember(&mut self, seq: u64, window: u64) {
        self.seen.insert(seq);
        if seq > window {
            let horizon = seq - window;
            self.seen = self.seen.split_off(&horizon);
        }
    }

    fn has_seen(&self, seq: u64) -> bool {
        self.seen.contains(&seq)
    }
}

/// Tracks sequence numbers for every `(symbol, stream)` pair.
#[derive(Debug, Clone)]
pub struct SequenceTracker {
    window: u64,
    streams: BTreeMap<(String, String), StreamState>,
}

impl Default for SequenceTracker {
    fn default() -> Self {
        Self::new(64)
    }
}

impl SequenceTracker {
    pub fn new(reorder_window: u64) -> Self {
        Self {
            window: reorder_window.max(1),
            streams: BTreeMap::new(),
        }
    }

    pub fn observe(&mut self, symbol: &str, stream: &str, seq: Option<u64>) -> SequenceVerdict {
        self.observe_at(symbol, stream, seq, 0)
    }

    /// Observe a sequence number. `now_ms` is unused for the verdict itself but
    /// kept for callers that need to timestamp gap events.
    pub fn observe_at(
        &mut self,
        symbol: &str,
        stream: &str,
        seq: Option<u64>,
        _now_ms: i64,
    ) -> SequenceVerdict {
        let Some(seq) = seq else {
            return SequenceVerdict::NoSequence;
        };
        let state = self
            .streams
            .entry((symbol.to_string(), stream.to_string()))
            .or_default();

        if state.has_seen(seq) {
            state.duplicates += 1;
            return SequenceVerdict::Duplicate { seq };
        }

        let verdict = match state.last_seq {
            None => SequenceVerdict::First,
            Some(last) if seq == last + 1 => SequenceVerdict::Ok,
            Some(last) if seq > last + 1 => {
                let missing = seq - last - 1;
                state.gaps += 1;
                SequenceVerdict::Gap {
                    expected: last + 1,
                    got: seq,
                    missing,
                }
            }
            Some(_) => {
                state.out_of_order += 1;
                SequenceVerdict::OutOfOrder {
                    expected: state.last_seq.map(|s| s + 1).unwrap_or(seq),
                    got: seq,
                }
            }
        };

        state.highest = state.highest.max(seq);
        state.last_seq = Some(state.highest);
        state.remember(seq, self.window);
        verdict
    }

    pub fn state(&self, symbol: &str, stream: &str) -> Option<&StreamState> {
        self.streams.get(&(symbol.to_string(), stream.to_string()))
    }

    pub fn total_gaps(&self) -> u64 {
        self.streams.values().map(|s| s.gaps).sum()
    }

    pub fn total_duplicates(&self) -> u64 {
        self.streams.values().map(|s| s.duplicates).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_then_consecutive_numbers_are_quiet() {
        let mut t = SequenceTracker::new(8);
        assert_eq!(
            t.observe("EURUSD", "quote", Some(1)),
            SequenceVerdict::First
        );
        assert_eq!(t.observe("EURUSD", "quote", Some(2)), SequenceVerdict::Ok);
        assert_eq!(t.observe("EURUSD", "quote", Some(3)), SequenceVerdict::Ok);
        assert_eq!(t.total_gaps(), 0);
    }

    #[test]
    fn gap_is_reported_with_the_missing_count() {
        let mut t = SequenceTracker::new(8);
        t.observe("EURUSD", "quote", Some(1));
        assert_eq!(
            t.observe("EURUSD", "quote", Some(5)),
            SequenceVerdict::Gap {
                expected: 2,
                got: 5,
                missing: 3
            }
        );
        assert_eq!(t.total_gaps(), 1);
    }

    #[test]
    fn duplicate_is_detected_not_accepted_as_new() {
        let mut t = SequenceTracker::new(8);
        t.observe("EURUSD", "quote", Some(1));
        t.observe("EURUSD", "quote", Some(2));
        assert_eq!(
            t.observe("EURUSD", "quote", Some(2)),
            SequenceVerdict::Duplicate { seq: 2 }
        );
        assert_eq!(t.total_duplicates(), 1);
    }

    #[test]
    fn late_arrival_within_window_is_out_of_order() {
        let mut t = SequenceTracker::new(8);
        t.observe("EURUSD", "quote", Some(1));
        t.observe("EURUSD", "quote", Some(3));
        assert_eq!(
            t.observe("EURUSD", "quote", Some(2)),
            SequenceVerdict::OutOfOrder {
                expected: 4,
                got: 2
            }
        );
        assert_eq!(t.state("EURUSD", "quote").unwrap().out_of_order, 1);
    }

    #[test]
    fn streams_are_tracked_independently_per_symbol_and_kind() {
        let mut t = SequenceTracker::new(8);
        t.observe("EURUSD", "quote", Some(10));
        t.observe("EURUSD", "book", Some(500));
        assert_eq!(
            t.observe("GBPUSD", "quote", Some(1)),
            SequenceVerdict::First
        );
        assert_eq!(t.state("EURUSD", "quote").unwrap().last_seq, Some(10));
        assert_eq!(t.state("EURUSD", "book").unwrap().last_seq, Some(500));
    }

    #[test]
    fn missing_sequence_numbers_are_not_treated_as_gaps() {
        let mut t = SequenceTracker::new(8);
        assert_eq!(
            t.observe("EURUSD", "quote", None),
            SequenceVerdict::NoSequence
        );
        assert_eq!(t.total_gaps(), 0);
    }

    #[test]
    fn old_duplicates_fall_outside_the_window_but_are_still_flagged() {
        let mut t = SequenceTracker::new(2);
        t.observe("EURUSD", "quote", Some(1));
        t.observe("EURUSD", "quote", Some(2));
        t.observe("EURUSD", "quote", Some(10));
        // seq 1 is outside the window -> seen as out-of-order, never accepted as new
        let v = t.observe("EURUSD", "quote", Some(1));
        assert!(v.is_problem(), "{v:?}");
    }
}
