//! Synthetic gateway: deterministic quotes and specs for the simulated EA,
//! integration tests and load checks.
//!
//! This is *not* market data. It exists so that everything downstream of the
//! gateway can be exercised without a live MT5 terminal, and so that the
//! acceptance test is reproducible (fixed seed, fixed walk).

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::wire::WireSpec;

/// Digits, tick size and a plausible starting price per supported instrument.
pub fn symbol_meta(symbol: &str) -> Option<(&'static str, u8, &'static str)> {
    match symbol.to_ascii_uppercase().as_str() {
        "EURUSD" => Some(("0.00001", 5, "1.08500")),
        "GBPUSD" => Some(("0.00001", 5, "1.26500")),
        "USDJPY" => Some(("0.001", 3, "151.200")),
        "XAUUSD" => Some(("0.01", 2, "2043.00")),
        _ => None,
    }
}

/// A contract specification as the EA would report it after `SymbolInfoDouble`.
pub fn wire_spec_for(symbol: &str, depth_available: bool) -> Option<WireSpec> {
    let (tick, digits, _) = symbol_meta(symbol)?;
    let upper = symbol.to_ascii_uppercase();
    let (contract_size, tick_value) = match upper.as_str() {
        "XAUUSD" => ("100", "1.0"),
        "USDJPY" => ("100000", "0.67"),
        _ => ("100000", "1.0"),
    };
    Some(WireSpec {
        symbol: upper,
        digits: i32::from(digits),
        point: tick.to_string(),
        tick_size: tick.to_string(),
        contract_size: contract_size.to_string(),
        tick_value: tick_value.to_string(),
        min_volume: "0.01".to_string(),
        max_volume: "50".to_string(),
        volume_step: "0.01".to_string(),
        account_currency: "USD".to_string(),
        depth_available,
        broker: "sim-broker".to_string(),
        description: format!("{symbol} (simulated)"),
        captured_time_ns: 0,
    })
}

/// Deterministic pseudo-random walk over integer ticks.
#[derive(Debug, Clone)]
pub struct PriceWalk {
    symbol: String,
    tick_size: Decimal,
    digits: u8,
    ticks: i64,
    state: u64,
    max_step: i64,
}

impl PriceWalk {
    pub fn new(symbol: &str, seed: u64) -> Option<Self> {
        let (tick, digits, base) = symbol_meta(symbol)?;
        let tick_size = Decimal::from_str_exact(tick).ok()?;
        let base_ticks = (Decimal::from_str_exact(base).ok()? / tick_size).to_i64()?;
        Some(Self {
            symbol: symbol.to_ascii_uppercase(),
            tick_size,
            digits,
            ticks: base_ticks,
            state: seed | 1,
            max_step: 3,
        })
    }

    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    /// 64-bit LCG (Numerical Recipes constants): deterministic across platforms.
    fn next_u64(&mut self) -> u64 {
        self.state = self
            .state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.state
    }

    fn step(&mut self) -> i64 {
        let r = (self.next_u64() >> 33) as i64 % (2 * self.max_step + 1);
        r - self.max_step
    }

    /// Next bid/ask pair, already formatted with the instrument's digits.
    pub fn next_quote(&mut self) -> (String, String) {
        self.ticks += self.step();
        let spread_ticks = 2;
        let bid = self.ticks;
        let ask = self.ticks + spread_ticks;
        (self.format(bid), self.format(ask))
    }

    /// Current best bid/ask without advancing (for depth snapshots).
    pub fn current(&self) -> (String, String) {
        (self.format(self.ticks), self.format(self.ticks + 2))
    }

    fn format(&self, ticks: i64) -> String {
        let price = Decimal::from(ticks) * self.tick_size;
        format!("{:.*}", self.digits as usize, price)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn walks_are_reproducible_for_a_seed() {
        let mut a = PriceWalk::new("EURUSD", 42).unwrap();
        let mut b = PriceWalk::new("EURUSD", 42).unwrap();
        for _ in 0..50 {
            assert_eq!(a.next_quote(), b.next_quote());
        }
    }

    #[test]
    fn quotes_are_formatted_per_instrument() {
        let mut fx = PriceWalk::new("EURUSD", 1).unwrap();
        let (bid, ask) = fx.next_quote();
        assert_eq!(bid.len(), 7, "{bid}");
        assert_ne!(bid, ask);

        let mut jpy = PriceWalk::new("USDJPY", 1).unwrap();
        let (bid, _) = jpy.next_quote();
        assert_eq!(bid.len(), 7, "{bid}");

        let mut gold = PriceWalk::new("XAUUSD", 1).unwrap();
        let (bid, _) = gold.next_quote();
        assert!(bid.contains('.'), "{bid}");
        assert_eq!(bid.split('.').nth(1).unwrap().len(), 2);
    }

    #[test]
    fn spread_is_two_ticks() {
        let mut walk = PriceWalk::new("EURUSD", 7).unwrap();
        let (bid, ask) = walk.next_quote();
        let bid: Decimal = bid.parse().unwrap();
        let ask: Decimal = ask.parse().unwrap();
        assert_eq!((ask - bid) / Decimal::new(1, 5), Decimal::from(2));
    }

    #[test]
    fn unsupported_symbol_has_no_walk() {
        assert!(PriceWalk::new("AUDCAD", 1).is_none());
    }
}
