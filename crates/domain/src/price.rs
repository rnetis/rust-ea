//! Prices as integer tick counts.
//!
//! Order prices are never `f64`. A price is an `i64` count of the broker's own
//! `SYMBOL_TRADE_TICK_SIZE` for that symbol, so equality, ordering and
//! arithmetic are exact. Conversion from a decimal string is checked against
//! the tick grid; a sub-tick price is an error, not something to round away.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A price expressed as a whole number of ticks for its instrument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
pub struct PriceTicks(pub i64);

impl PriceTicks {
    pub const ZERO: PriceTicks = PriceTicks(0);

    pub const fn new(ticks: i64) -> Self {
        PriceTicks(ticks)
    }

    pub const fn as_i64(self) -> i64 {
        self.0
    }

    /// Absolute distance in ticks.
    pub fn distance(self, other: PriceTicks) -> i64 {
        (self.0 - other.0).abs()
    }

    /// Signed displacement `self - other` in ticks.
    pub fn diff(self, other: PriceTicks) -> i64 {
        self.0 - other.0
    }
}

impl std::fmt::Display for PriceTicks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}t", self.0)
    }
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum PriceError {
    #[error("price is not a finite decimal")]
    NonFinite,
    #[error("price must not be negative, got {0}")]
    Negative(Decimal),
    #[error("price {0} is not on the tick grid of {1}")]
    SubTick(Decimal, Decimal),
    #[error("price out of representable range: {0}")]
    OutOfRange(Decimal),
    #[error("tick size must be positive, got {0}")]
    InvalidTickSize(Decimal),
}

/// Tick size plus display digits for one instrument.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PriceScale {
    tick_size: Decimal,
    digits: u8,
}

impl PriceScale {
    pub fn new(tick_size: Decimal, digits: u8) -> Result<Self, PriceError> {
        if tick_size <= Decimal::ZERO {
            return Err(PriceError::InvalidTickSize(tick_size));
        }
        if digits > 12 {
            return Err(PriceError::OutOfRange(Decimal::from(digits)));
        }
        Ok(Self { tick_size, digits })
    }

    pub fn tick_size(&self) -> Decimal {
        self.tick_size
    }

    pub fn digits(&self) -> u8 {
        self.digits
    }

    /// Convert a decimal price into ticks, refusing sub-tick values.
    ///
    /// Brokers occasionally report a price one tick off the grid because of
    /// float formatting upstream; a tolerance of 1e-7 ticks absorbs that without
    /// accepting a genuinely off-grid price.
    pub fn to_ticks(&self, price: Decimal) -> Result<PriceTicks, PriceError> {
        if price < Decimal::ZERO {
            return Err(PriceError::Negative(price));
        }
        let ratio = price / self.tick_size;
        let rounded = ratio.round();
        let tolerance = Decimal::new(1, 7);
        if (ratio - rounded).abs() > tolerance {
            return Err(PriceError::SubTick(price, self.tick_size));
        }
        let ticks = rounded.to_i64().ok_or(PriceError::OutOfRange(price))?;
        Ok(PriceTicks(ticks))
    }

    /// Convert ticks back into a decimal price on the tick grid.
    pub fn to_price(&self, ticks: PriceTicks) -> Decimal {
        let mut p = Decimal::from(ticks.0) * self.tick_size;
        p.rescale(u32::from(self.digits));
        p
    }

    /// Convert ticks into a fixed-digit price string (used on the wire and in
    /// log records so that a price always round-trips exactly).
    pub fn to_price_str(&self, ticks: PriceTicks) -> String {
        format!(
            "{:.*}",
            self.digits as usize,
            self.to_price(ticks)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn eurusd() -> PriceScale {
        PriceScale::new(Decimal::from_str("0.00001").unwrap(), 5).unwrap()
    }

    #[test]
    fn forex_prices_round_trip_exactly() {
        let s = eurusd();
        let t = s.to_ticks(Decimal::from_str("1.08501").unwrap()).unwrap();
        assert_eq!(t.as_i64(), 108_501);
        assert_eq!(s.to_price(t), Decimal::from_str("1.08501").unwrap());
        assert_eq!(s.to_price_str(t), "1.08501");
    }

    #[test]
    fn jpy_prices_use_three_digits() {
        let s = PriceScale::new(Decimal::from_str("0.001").unwrap(), 3).unwrap();
        let t = s.to_ticks(Decimal::from_str("151.234").unwrap()).unwrap();
        assert_eq!(t.as_i64(), 151_234);
        assert_eq!(s.to_price_str(t), "151.234");
    }

    #[test]
    fn gold_prices_use_two_digits() {
        let s = PriceScale::new(Decimal::from_str("0.01").unwrap(), 2).unwrap();
        let t = s.to_ticks(Decimal::from_str("2043.17").unwrap()).unwrap();
        assert_eq!(t.as_i64(), 204_317);
        assert_eq!(s.to_price_str(t), "2043.17");
    }

    #[test]
    fn sub_tick_price_is_rejected_not_rounded() {
        let s = eurusd();
        let err = s.to_ticks(Decimal::from_str("1.085015").unwrap()).unwrap_err();
        assert!(matches!(err, PriceError::SubTick(..)), "{err:?}");
    }

    #[test]
    fn negative_price_is_rejected() {
        let s = eurusd();
        assert!(s.to_ticks(Decimal::from_str("-1.0").unwrap()).is_err());
    }

    #[test]
    fn zero_tick_size_is_refused_at_construction() {
        assert!(PriceScale::new(Decimal::ZERO, 5).is_err());
    }

    #[test]
    fn tick_distance_is_signed_and_absolute() {
        let a = PriceTicks(100);
        let b = PriceTicks(140);
        assert_eq!(b.diff(a), 40);
        assert_eq!(a.diff(b), -40);
        assert_eq!(b.distance(a), 40);
    }
}
