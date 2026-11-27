//! The session manifest: what a recording contains and under which contract
//! specifications it was captured.
//!
//! Tick prices in the event log are integer counts, so a recording is only
//! interpretable together with the tick size of each instrument. The manifest is
//! written once, at the start of a session, and is never rewritten.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use quant_common::time::wall_ns_to_rfc3339;
use quant_domain::InstrumentSpec;

pub const MANIFEST_FILE: &str = "session.json";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManifestInstrument {
    pub symbol: String,
    pub description: String,
    pub digits: u8,
    pub point: String,
    pub tick_size: String,
    pub contract_size: String,
    pub tick_value: String,
    pub min_volume: String,
    pub max_volume: String,
    pub volume_step: String,
    pub account_currency: String,
    pub depth_available: bool,
    pub broker: String,
    pub captured_time_ns: i64,
}

impl ManifestInstrument {
    pub fn from_spec(spec: &InstrumentSpec) -> Self {
        Self {
            symbol: spec.symbol.to_string(),
            description: spec.description.clone(),
            digits: spec.scale.digits(),
            point: spec.scale.tick_size().to_string(),
            tick_size: spec.scale.tick_size().to_string(),
            contract_size: spec.contract_size.to_string(),
            tick_value: spec.tick_value.to_string(),
            min_volume: spec.min_volume.to_string(),
            max_volume: spec.max_volume.to_string(),
            volume_step: spec.volume_step.to_string(),
            account_currency: spec.account_currency.clone(),
            depth_available: spec.depth_available,
            broker: spec.broker.clone(),
            captured_time_ns: spec.captured_time_ns,
        }
    }

    pub fn to_spec(&self) -> Result<InstrumentSpec, String> {
        use quant_domain::price::PriceScale;
        let dec = |field: &str, v: &str| -> Result<rust_decimal::Decimal, String> {
            rust_decimal::Decimal::from_str_exact(v).map_err(|e| format!("{field} `{v}`: {e}"))
        };
        let symbol = quant_domain::Symbol::new(&self.symbol).map_err(|e| e.to_string())?;
        let scale = PriceScale::new(dec("tick_size", &self.tick_size)?, self.digits)
            .map_err(|e| e.to_string())?;
        InstrumentSpec::new(
            symbol,
            self.description.clone(),
            scale,
            dec("contract_size", &self.contract_size)?,
            dec("tick_value", &self.tick_value)?,
            dec("min_volume", &self.min_volume)?,
            dec("max_volume", &self.max_volume)?,
            dec("volume_step", &self.volume_step)?,
            self.account_currency.clone(),
            self.depth_available,
            40,
            20,
            self.broker.clone(),
            self.captured_time_ns,
        )
        .map_err(|e| e.to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionManifest {
    pub schema_version: u32,
    pub software_version: String,
    pub session_id: String,
    pub created_at: String,
    pub created_at_ns: i64,
    pub account_alias: String,
    pub codec: String,
    pub broker: String,
    pub instruments: Vec<ManifestInstrument>,
}

impl SessionManifest {
    pub fn new(
        account_alias: &str,
        codec: &str,
        broker: &str,
        specs: &[InstrumentSpec],
        now_wall_ns: i64,
    ) -> Self {
        let session_id = uuid::Uuid::new_v4().to_string();
        Self {
            schema_version: quant_ingestion::RECORD_SCHEMA_VERSION,
            software_version: format!("mt5-bridge {}", env!("CARGO_PKG_VERSION")),
            session_id,
            created_at: wall_ns_to_rfc3339(now_wall_ns),
            created_at_ns: now_wall_ns,
            account_alias: account_alias.to_string(),
            codec: codec.to_string(),
            broker: broker.to_string(),
            instruments: specs.iter().map(ManifestInstrument::from_spec).collect(),
        }
    }

    pub fn write(&self, dir: &Path) -> std::io::Result<PathBuf> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join(MANIFEST_FILE);
        let text = serde_json::to_string_pretty(self)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        std::fs::write(&path, text)?;
        Ok(path)
    }

    pub fn read(dir: &Path) -> std::io::Result<Self> {
        let path = dir.join(MANIFEST_FILE);
        let text = std::fs::read_to_string(&path)?;
        serde_json::from_str(&text)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quant_domain::price::PriceScale;

    fn spec() -> InstrumentSpec {
        InstrumentSpec::new(
            quant_domain::Symbol::new("XAUUSD").unwrap(),
            "Gold".to_string(),
            PriceScale::new(rust_decimal::Decimal::new(1, 2), 2).unwrap(),
            rust_decimal::Decimal::from(100),
            rust_decimal::Decimal::ONE,
            rust_decimal::Decimal::new(1, 2),
            rust_decimal::Decimal::from(50),
            rust_decimal::Decimal::new(1, 2),
            "USD".to_string(),
            true,
            30,
            20,
            "demo".to_string(),
            42,
        )
        .unwrap()
    }

    #[test]
    fn manifest_round_trips_specs() {
        let dir = tempfile::tempdir().unwrap();
        let m = SessionManifest::new("acct", "json", "demo", &[spec()], 1_000);
        m.write(dir.path()).unwrap();
        let back = SessionManifest::read(dir.path()).unwrap();
        assert_eq!(back.instruments.len(), 1);
        let spec_back = back.instruments[0].to_spec().unwrap();
        assert_eq!(spec_back.symbol.as_str(), "XAUUSD");
        assert_eq!(
            spec_back.scale.tick_size(),
            rust_decimal::Decimal::new(1, 2)
        );
        assert!(spec_back.depth_available);
    }
}
