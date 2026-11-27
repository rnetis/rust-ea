//! Clock helpers.
//!
//! Three timelines are recorded for every event:
//!  * `source_time_ns`  - the broker/MT5 timestamp, stored verbatim.
//!  * `receive_time_ns` - local wall clock at reception (UTC, nanoseconds).
//!  * `receive_monotonic_ns` - a monotonic clock, used only for latency maths.
//!
//! Latency is never computed from the wall clock: NTP steps would corrupt it.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Local wall clock in nanoseconds since the Unix epoch (UTC).
pub fn now_wall_ns() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos().min(i64::MAX as u128) as i64,
        // A clock before 1970 is not a supported configuration; saturate rather
        // than panic so that a broken host clock cannot take the feed down.
        Err(_) => 0,
    }
}

/// Monotonic nanoseconds, only meaningful within this process lifetime.
pub fn now_monotonic_ns() -> u64 {
    static EPOCH: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let epoch = EPOCH.get_or_init(Instant::now);
    epoch.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

/// RFC3339 representation of a wall-clock nanosecond timestamp, in UTC.
pub fn wall_ns_to_rfc3339(ns: i64) -> String {
    match chrono::DateTime::from_timestamp(ns / 1_000_000_000, (ns % 1_000_000_000).max(0) as u32) {
        Some(dt) => dt.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
        None => "invalid-timestamp".to_string(),
    }
}

/// Parse an RFC3339 timestamp into wall-clock nanoseconds.
pub fn rfc3339_to_wall_ns(s: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|dt| dt.timestamp_nanos_opt().unwrap_or(i64::MAX))
}

/// Milliseconds between two wall-clock nanosecond stamps (b - a).
pub fn ms_between(a_ns: i64, b_ns: i64) -> i64 {
    (b_ns - a_ns) / 1_000_000
}

/// Saturating duration -> nanoseconds.
pub fn duration_ns(d: Duration) -> u64 {
    d.as_nanos().min(u64::MAX as u128) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wall_clock_round_trips_through_rfc3339() {
        let ns = 1_795_780_000_123_456_789;
        let text = wall_ns_to_rfc3339(ns);
        assert!(text.starts_with("2026-11-"));
        let back = rfc3339_to_wall_ns(&text).expect("parses");
        assert_eq!(back, ns);
    }

    #[test]
    fn monotonic_clock_never_goes_backwards() {
        let a = now_monotonic_ns();
        let b = now_monotonic_ns();
        assert!(b >= a);
    }

    #[test]
    fn millisecond_difference_handles_negative_delta() {
        assert_eq!(ms_between(2_000_000_000, 1_500_000_000), -500);
    }
}
