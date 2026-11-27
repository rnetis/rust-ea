//! Instrument contract specifications.
//!
//! Nothing here is hard-coded per symbol: every value comes from the broker via
//! `SymbolInfoDouble` / `SymbolInfoInteger` as reported by the MQL5 gateway.
//! XAUUSD is a broker-specific gold CFD/spot contract and is treated exactly
//! like any other instrument with its own tick size, contract size and tick
//! value - there is no special-cased "10 oz" assumption anywhere.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::ids::Symbol;
use crate::price::{PriceScale, PriceTicks};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InstrumentSpec {
    pub symbol: Symbol,
    pub description: String,
    pub scale: PriceScale,
    pub contract_size: Decimal,
    /// `SYMBOL_TRADE_TICK_VALUE`: account-currency value of one tick per lot.
    pub tick_value: Decimal,
    pub min_volume: Decimal,
    pub max_volume: Decimal,
    pub volume_step: Decimal,
    pub account_currency: String,
    /// Whether the broker actually serves market depth for this symbol.
    pub depth_available: bool,
    pub max_spread_ticks: u32,
    pub max_slippage_points: u32,
    pub broker: String,
    /// When the broker reported these values (staleness is a data-quality input).
    pub captured_time_ns: i64,
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum SpecError {
    #[error("tick size must be positive")]
    InvalidTickSize,
    #[error("tick value must be positive, got {0}")]
    InvalidTickValue(Decimal),
    #[error("contract size must be positive, got {0}")]
    InvalidContractSize(Decimal),
    #[error("volume_step must be positive, got {0}")]
    InvalidVolumeStep(Decimal),
    #[error("inconsistent volume bounds: min={min} max={max}")]
    InvalidVolumeBounds { min: Decimal, max: Decimal },
    #[error("volume {0} is below the broker minimum {1}")]
    VolumeBelowMinimum(Decimal, Decimal),
    #[error("volume {0} exceeds the broker maximum {1}")]
    VolumeAboveMaximum(Decimal, Decimal),
    #[error("stop distance must be positive, got {0} ticks")]
    InvalidStopDistance(i64),
    #[error("equity and risk fraction must be positive")]
    InvalidRiskInputs,
}

impl InstrumentSpec {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        symbol: Symbol,
        description: String,
        scale: PriceScale,
        contract_size: Decimal,
        tick_value: Decimal,
        min_volume: Decimal,
        max_volume: Decimal,
        volume_step: Decimal,
        account_currency: String,
        depth_available: bool,
        max_spread_ticks: u32,
        max_slippage_points: u32,
        broker: String,
        captured_time_ns: i64,
    ) -> Result<Self, SpecError> {
        if scale.tick_size() <= Decimal::ZERO {
            return Err(SpecError::InvalidTickSize);
        }
        if tick_value <= Decimal::ZERO {
            return Err(SpecError::InvalidTickValue(tick_value));
        }
        if contract_size <= Decimal::ZERO {
            return Err(SpecError::InvalidContractSize(contract_size));
        }
        if volume_step <= Decimal::ZERO {
            return Err(SpecError::InvalidVolumeStep(volume_step));
        }
        if min_volume <= Decimal::ZERO || min_volume > max_volume {
            return Err(SpecError::InvalidVolumeBounds {
                min: min_volume,
                max: max_volume,
            });
        }
        Ok(Self {
            symbol,
            description,
            scale,
            contract_size,
            tick_value,
            min_volume,
            max_volume,
            volume_step,
            account_currency,
            depth_available,
            max_spread_ticks,
            max_slippage_points,
            broker,
            captured_time_ns,
        })
    }

    /// Account-currency value of one tick per lot.
    pub fn money_per_tick_per_lot(&self) -> Decimal {
        self.tick_value
    }

    /// Account-currency value of a one-unit price move per lot.
    pub fn money_per_price_unit_per_lot(&self) -> Decimal {
        self.tick_value / self.scale.tick_size()
    }

    /// Monetary risk of `volume` lots over `stop_ticks` ticks of adverse move.
    pub fn risk_amount(&self, volume: Decimal, stop_ticks: i64) -> Decimal {
        volume * Decimal::from(stop_ticks.max(0)) * self.tick_value
    }

    /// Round a desired volume down to the broker's step grid and clamp it to
    /// `[min_volume, max_volume]`; refuse anything that cannot trade.
    pub fn normalize_volume(&self, desired: Decimal) -> Result<Decimal, SpecError> {
        if desired <= Decimal::ZERO {
            return Err(SpecError::VolumeBelowMinimum(desired, self.min_volume));
        }
        let capped = desired.min(self.max_volume);
        let steps = (capped / self.volume_step).floor();
        let mut volume = steps * self.volume_step;
        // Remove any residue introduced by division so that the value is an
        // exact multiple of the step (important for MT5 order validation).
        volume.rescale(self.volume_step.scale());
        if volume < self.min_volume {
            return Err(SpecError::VolumeBelowMinimum(
                self.min_volume,
                self.min_volume,
            ));
        }
        if volume > self.max_volume {
            return Err(SpecError::VolumeAboveMaximum(volume, self.max_volume));
        }
        Ok(volume)
    }

    pub fn is_volume_valid(&self, volume: Decimal) -> bool {
        volume >= self.min_volume
            && volume <= self.max_volume
            && (volume / self.volume_step).fract().is_zero()
    }

    /// Size a position so that a stop-out loses at most `equity * risk_fraction`.
    ///
    /// Returns `None` when the minimum tradable volume would already exceed the
    /// risk budget - the setup is then simply not tradeable, not "rounded up".
    pub fn volume_for_risk(
        &self,
        equity: Decimal,
        risk_fraction: Decimal,
        stop_ticks: i64,
    ) -> Result<Option<Decimal>, SpecError> {
        if equity <= Decimal::ZERO || risk_fraction <= Decimal::ZERO {
            return Err(SpecError::InvalidRiskInputs);
        }
        if stop_ticks <= 0 {
            return Err(SpecError::InvalidStopDistance(stop_ticks));
        }
        let risk_budget = equity * risk_fraction;
        let per_lot = self.risk_amount(Decimal::ONE, stop_ticks);
        if per_lot <= Decimal::ZERO {
            return Err(SpecError::InvalidTickValue(self.tick_value));
        }
        // Always round *down* to the step grid: rounding up would breach the
        // risk budget, which is a hard constraint, not a preference.
        let mut raw = risk_budget / per_lot;
        raw.rescale(12);
        let steps = (raw / self.volume_step).floor();
        let mut volume = steps * self.volume_step;
        volume.rescale(self.volume_step.scale());
        if volume < self.min_volume {
            return Ok(None);
        }
        let volume = volume.min(self.max_volume);
        debug_assert!(self.risk_amount(volume, stop_ticks) <= risk_budget);
        Ok(Some(volume))
    }

    /// Distance in ticks between an entry and a stop, as a positive integer.
    pub fn stop_distance_ticks(&self, entry: PriceTicks, stop: PriceTicks) -> i64 {
        entry.distance(stop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn fx(symbol: &str, tick: &str, digits: u8) -> InstrumentSpec {
        InstrumentSpec::new(
            Symbol::new(symbol).unwrap(),
            String::new(),
            PriceScale::new(Decimal::from_str(tick).unwrap(), digits).unwrap(),
            Decimal::from(100_000),
            Decimal::ONE,
            Decimal::from_str("0.01").unwrap(),
            Decimal::from(100),
            Decimal::from_str("0.01").unwrap(),
            "USD".to_string(),
            false,
            10,
            20,
            "test-broker".to_string(),
            0,
        )
        .unwrap()
    }

    fn gold() -> InstrumentSpec {
        InstrumentSpec::new(
            Symbol::new("XAUUSD").unwrap(),
            "Gold vs USD".to_string(),
            PriceScale::new(Decimal::from_str("0.01").unwrap(), 2).unwrap(),
            Decimal::from(100),
            Decimal::from_str("1.00").unwrap(),
            Decimal::from_str("0.01").unwrap(),
            Decimal::from(50),
            Decimal::from_str("0.01").unwrap(),
            "USD".to_string(),
            true,
            30,
            20,
            "test-broker".to_string(),
            0,
        )
        .unwrap()
    }

    #[test]
    fn volume_is_rounded_down_to_step() {
        let spec = fx("EURUSD", "0.00001", 5);
        let v = spec
            .normalize_volume(Decimal::from_str("0.037").unwrap())
            .unwrap();
        assert_eq!(v, Decimal::from_str("0.03").unwrap());
        assert!(spec.is_volume_valid(v));
    }

    #[test]
    fn volume_below_minimum_is_refused() {
        let spec = fx("EURUSD", "0.00001", 5);
        assert!(matches!(
            spec.normalize_volume(Decimal::from_str("0.004").unwrap()),
            Err(SpecError::VolumeBelowMinimum(..))
        ));
    }

    #[test]
    fn volume_above_maximum_is_clamped() {
        let spec = fx("EURUSD", "0.00001", 5);
        let v = spec.normalize_volume(Decimal::from(1_000)).unwrap();
        assert_eq!(v, spec.max_volume);
    }

    #[test]
    fn risk_amount_uses_broker_tick_value() {
        let spec = fx("EURUSD", "0.00001", 5);
        // 0.10 lots, 200 ticks (20 pips) adverse: 0.10 * 200 * 1.0 = 20 USD
        let risk = spec.risk_amount(Decimal::from_str("0.10").unwrap(), 200);
        assert_eq!(risk, Decimal::from(20));
    }

    #[test]
    fn gold_risk_uses_its_own_contract() {
        let spec = gold();
        // 1 lot, 300 ticks (3.00 USD) adverse: 1 * 300 * 1.00 = 300 USD
        let risk = spec.risk_amount(Decimal::ONE, 300);
        assert_eq!(risk, Decimal::from(300));
        // Money per 1.00 price unit per lot = tick_value / tick_size = 100
        assert_eq!(spec.money_per_price_unit_per_lot(), Decimal::from(100));
    }

    #[test]
    fn sizing_respects_the_risk_budget() {
        let spec = fx("EURUSD", "0.00001", 5);
        let equity = Decimal::from(10_000);
        let fraction = Decimal::from_str("0.0025").unwrap(); // 0.25%
        let v = spec
            .volume_for_risk(equity, fraction, 200)
            .unwrap()
            .expect("tradeable");
        // 25 USD budget / (200 ticks * 1.0) = 0.125 lots -> floor to 0.12
        assert_eq!(v, Decimal::from_str("0.12").unwrap());
        assert!(spec.risk_amount(v, 200) <= equity * fraction);
    }

    #[test]
    fn sizing_returns_none_when_minimum_lot_exceeds_budget() {
        let spec = fx("EURUSD", "0.00001", 5);
        // 100 USD equity * 0.25% = 0.25 USD budget; 0.01 lots over 500 ticks = 5 USD
        let v = spec
            .volume_for_risk(
                Decimal::from(100),
                Decimal::from_str("0.0025").unwrap(),
                500,
            )
            .unwrap();
        assert_eq!(v, None);
    }

    #[test]
    fn stop_distance_is_absolute() {
        let spec = fx("EURUSD", "0.00001", 5);
        let entry = spec
            .scale
            .to_ticks(Decimal::from_str("1.08500").unwrap())
            .unwrap();
        let stop = spec
            .scale
            .to_ticks(Decimal::from_str("1.08300").unwrap())
            .unwrap();
        assert_eq!(spec.stop_distance_ticks(entry, stop), 200);
        assert_eq!(spec.stop_distance_ticks(stop, entry), 200);
    }

    #[test]
    fn invalid_specs_are_refused() {
        let bad = InstrumentSpec::new(
            Symbol::new("EURUSD").unwrap(),
            String::new(),
            PriceScale::new(Decimal::from_str("0.00001").unwrap(), 5).unwrap(),
            Decimal::from(100_000),
            Decimal::ZERO, // tick value must be positive
            Decimal::from_str("0.01").unwrap(),
            Decimal::from(100),
            Decimal::from_str("0.01").unwrap(),
            "USD".to_string(),
            false,
            10,
            20,
            "b".to_string(),
            0,
        );
        assert_eq!(bad, Err(SpecError::InvalidTickValue(Decimal::ZERO)));
    }
}
