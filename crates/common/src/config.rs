//! Process configuration, loaded from TOML with a small, explicit schema.
//!
//! Every value here is a *safety* setting, not an optimised parameter: the
//! defaults are deliberately conservative and the validation rules refuse a
//! configuration that could silently weaken data-quality guarantees.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Wire codec negotiated with the MQL5 gateway.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireCodec {
    /// Newline-delimited JSON. MQL5-native, used for development and debugging.
    Json,
    /// 4-byte big-endian length prefix + prost protobuf. Production transport.
    Protobuf,
}

impl WireCodec {
    pub fn as_str(self) -> &'static str {
        match self {
            WireCodec::Json => "json",
            WireCodec::Protobuf => "protobuf",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "json" => Some(WireCodec::Json),
            "protobuf" | "proto" => Some(WireCodec::Protobuf),
            _ => None,
        }
    }
}

impl std::fmt::Display for WireCodec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub wire: WireConfig,
    pub auth: AuthConfig,
    pub recording: RecordingConfig,
    pub health: HealthConfig,
    pub quality: QualityConfig,
    /// Internal account alias used in every record. Never the broker login.
    #[serde(default = "default_account_alias")]
    pub account_alias: String,
    #[serde(default)]
    pub instruments: Vec<InstrumentConfig>,
}

fn default_account_alias() -> String {
    "acct-dev".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireConfig {
    /// Gateway listener. Localhost only: the MT5 gateway is never exposed.
    pub listen: String,
    /// Codec the listener accepts for *new* connections.
    pub codec: WireCodec,
    pub max_frame_bytes: usize,
    pub handshake_timeout_ms: u64,
    pub idle_timeout_ms: u64,
    /// Bounded reordering window applied to per-stream sequence numbers.
    pub reorder_window: u64,
    /// Permit both listeners to bind a non-loopback address.
    ///
    /// The architecture assumes the EA and this process share a host. Refusing
    /// a non-loopback bind by default means a copy/paste misconfiguration
    /// cannot silently expose an unauthenticated feed socket or the read-only
    /// HTTP surface to a network.
    #[serde(default)]
    pub allow_non_loopback: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthConfig {
    /// Name of the environment variable holding the shared secret.
    pub shared_secret_env: String,
    /// Development-only fallback. Refused unless `allow_insecure_dev_secret`.
    pub shared_secret_fallback: Option<String>,
    pub allow_insecure_dev_secret: bool,
    pub nonce_ttl_ms: u64,
    pub max_auth_attempts: u32,
    /// Maximum accepted clock skew between gateway and broker stamps.
    pub max_clock_skew_ms: i64,
}

impl AuthConfig {
    /// Resolve the shared secret: environment first, explicit dev fallback last.
    pub fn resolve_secret(&self) -> Result<Vec<u8>, ConfigError> {
        if let Ok(v) = std::env::var(&self.shared_secret_env) {
            if !v.is_empty() {
                return Ok(v.into_bytes());
            }
        }
        match (&self.shared_secret_fallback, self.allow_insecure_dev_secret) {
            (Some(s), true) if !s.is_empty() => Ok(s.clone().into_bytes()),
            (Some(_), false) => Err(ConfigError::InsecureSecret {
                env: self.shared_secret_env.clone(),
            }),
            _ => Err(ConfigError::MissingSecret(self.shared_secret_env.clone())),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordingConfig {
    /// Directory for the raw, append-only event log.
    pub directory: PathBuf,
    pub flush_interval_ms: u64,
    /// Rotate the append-only log at this size (bytes).
    pub max_file_bytes: u64,
    /// Keep the raw log after normalisation. Raw events are never discarded:
    /// derived series must always be reproducible from the recording.
    pub keep_raw: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthConfig {
    pub listen: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityConfig {
    /// A quote older than this cannot be used for a trade proposal.
    pub stale_quote_ms: i64,
    /// A book older than this is reported STALE.
    pub stale_book_ms: i64,
    /// Absolute ceiling on quote age for ingestion to accept an event.
    pub max_quote_age_ms: i64,
    /// Default spread ceiling in ticks, overridable per instrument.
    pub max_spread_ticks: u32,
    /// Maximum accepted loss of the per-stream sequence counter.
    pub max_sequence_gap: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstrumentConfig {
    pub symbol: String,
    #[serde(default)]
    pub description: String,
    pub digits: i32,
    pub point: Decimal,
    pub tick_size: Decimal,
    pub contract_size: Decimal,
    pub tick_value: Decimal,
    pub min_volume: Decimal,
    pub max_volume: Decimal,
    pub volume_step: Decimal,
    pub account_currency: String,
    #[serde(default)]
    pub depth_available: bool,
    /// Per-instrument spread ceiling; falls back to `quality.max_spread_ticks`.
    #[serde(default)]
    pub max_spread_ticks: Option<u32>,
    #[serde(default)]
    pub max_slippage_points: Option<u32>,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read configuration {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid TOML in {path}: {source}")]
    Toml {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("invalid configuration: {0}")]
    Invalid(String),
    #[error("the shared secret environment variable `{0}` is not set")]
    MissingSecret(String),
    #[error(
        "an insecure development secret is configured but allow_insecure_dev_secret = false; \
         set {env} instead"
    )]
    InsecureSecret { env: String },
}

impl ConfigError {
    fn invalid(msg: impl Into<String>) -> Self {
        ConfigError::Invalid(msg.into())
    }
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        Self::from_toml_str(&text, path)
    }

    pub fn from_toml_str(text: &str, path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let cfg: Config = toml::from_str(text).map_err(|source| ConfigError::Toml {
            path: path.as_ref().to_path_buf(),
            source,
        })?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if self.wire.max_frame_bytes < 64 || self.wire.max_frame_bytes > 64 * 1024 * 1024 {
            return Err(ConfigError::invalid(format!(
                "wire.max_frame_bytes out of range: {}",
                self.wire.max_frame_bytes
            )));
        }
        let wire_addr: std::net::SocketAddr = self.wire.listen.parse().map_err(|_| {
            ConfigError::invalid(format!(
                "wire.listen is not a socket address: {}",
                self.wire.listen
            ))
        })?;
        let health_addr: std::net::SocketAddr = self.health.listen.parse().map_err(|_| {
            ConfigError::invalid(format!(
                "health.listen is not a socket address: {}",
                self.health.listen
            ))
        })?;
        if !self.wire.allow_non_loopback {
            for (name, addr) in [("wire.listen", wire_addr), ("health.listen", health_addr)] {
                if !addr.ip().is_loopback() {
                    return Err(ConfigError::invalid(format!(
                        "{name} is {} but is not a loopback address; set \
                         wire.allow_non_loopback = true only if this process really must \
                         be reachable from another host",
                        addr
                    )));
                }
            }
        }
        if self.wire.handshake_timeout_ms == 0 {
            return Err(ConfigError::invalid(
                "wire.handshake_timeout_ms must be positive",
            ));
        }
        if self.wire.idle_timeout_ms == 0 {
            return Err(ConfigError::invalid(
                "wire.idle_timeout_ms must be positive",
            ));
        }
        if self.auth.shared_secret_env.trim().is_empty() {
            return Err(ConfigError::invalid(
                "auth.shared_secret_env must name an environment variable",
            ));
        }
        if self.auth.nonce_ttl_ms == 0 {
            return Err(ConfigError::invalid("auth.nonce_ttl_ms must be positive"));
        }
        if self.auth.max_auth_attempts == 0 {
            return Err(ConfigError::invalid(
                "auth.max_auth_attempts must be at least 1",
            ));
        }
        if self.auth.max_clock_skew_ms < 0 {
            return Err(ConfigError::invalid(
                "auth.max_clock_skew_ms must not be negative",
            ));
        }
        if self.recording.flush_interval_ms == 0 {
            return Err(ConfigError::invalid(
                "recording.flush_interval_ms must be positive",
            ));
        }
        if self.quality.stale_quote_ms <= 0 {
            return Err(ConfigError::invalid(
                "quality.stale_quote_ms must be positive",
            ));
        }
        if self.quality.stale_book_ms <= 0 {
            return Err(ConfigError::invalid(
                "quality.stale_book_ms must be positive",
            ));
        }
        if self.quality.max_quote_age_ms < self.quality.stale_quote_ms {
            return Err(ConfigError::invalid(
                "quality.max_quote_age_ms must be at least quality.stale_quote_ms, \
                 otherwise an event could be accepted and stale at the same time",
            ));
        }
        if self.instruments.is_empty() {
            return Err(ConfigError::invalid(
                "at least one [[instruments]] entry is required",
            ));
        }

        let mut seen = HashSet::new();
        for inst in &self.instruments {
            if inst.symbol.trim().is_empty() {
                return Err(ConfigError::invalid("instrument symbol must not be empty"));
            }
            if !seen.insert(inst.symbol.clone()) {
                return Err(ConfigError::invalid(format!(
                    "duplicate instrument {}",
                    inst.symbol
                )));
            }
            if inst.tick_size <= Decimal::ZERO {
                return Err(ConfigError::invalid(format!(
                    "{}: tick_size must be positive",
                    inst.symbol
                )));
            }
            if inst.point <= Decimal::ZERO {
                return Err(ConfigError::invalid(format!(
                    "{}: point must be positive",
                    inst.symbol
                )));
            }
            if inst.volume_step <= Decimal::ZERO {
                return Err(ConfigError::invalid(format!(
                    "{}: volume_step must be positive",
                    inst.symbol
                )));
            }
            if inst.min_volume <= Decimal::ZERO || inst.min_volume > inst.max_volume {
                return Err(ConfigError::invalid(format!(
                    "{}: volume bounds are inconsistent (min={}, max={})",
                    inst.symbol, inst.min_volume, inst.max_volume
                )));
            }
            if inst.contract_size <= Decimal::ZERO {
                return Err(ConfigError::invalid(format!(
                    "{}: contract_size must be positive",
                    inst.symbol
                )));
            }
            if inst.digits < 0 || inst.digits > 12 {
                return Err(ConfigError::invalid(format!(
                    "{}: digits out of range: {}",
                    inst.symbol, inst.digits
                )));
            }
        }
        Ok(())
    }

    pub fn instrument(&self, symbol: &str) -> Option<&InstrumentConfig> {
        self.instruments
            .iter()
            .find(|i| i.symbol.eq_ignore_ascii_case(symbol))
    }

    pub fn symbols(&self) -> Vec<String> {
        self.instruments.iter().map(|i| i.symbol.clone()).collect()
    }
}

/// Development configuration used by tests and `--config none`.
///
/// It is intentionally marked insecure so that it can never be silently used
/// in a production run.
pub fn dev_config() -> Config {
    Config {
        wire: WireConfig {
            listen: "127.0.0.1:0".to_string(),
            codec: WireCodec::Json,
            max_frame_bytes: 1 << 20,
            handshake_timeout_ms: 5_000,
            idle_timeout_ms: 15_000,
            reorder_window: 8,
            allow_non_loopback: false,
        },
        auth: AuthConfig {
            shared_secret_env: "QUANT_GATEWAY_SECRET".to_string(),
            shared_secret_fallback: Some("dev-insecure-secret-change-me".to_string()),
            allow_insecure_dev_secret: true,
            nonce_ttl_ms: 5_000,
            max_auth_attempts: 3,
            max_clock_skew_ms: 30_000,
        },
        recording: RecordingConfig {
            directory: PathBuf::from("data/recordings"),
            flush_interval_ms: 500,
            max_file_bytes: 256 << 20,
            keep_raw: true,
        },
        health: HealthConfig {
            listen: "127.0.0.1:0".to_string(),
        },
        quality: QualityConfig {
            stale_quote_ms: 2_000,
            stale_book_ms: 3_000,
            max_quote_age_ms: 60_000,
            max_spread_ticks: 40,
            max_sequence_gap: 0,
        },
        account_alias: "acct-dev".to_string(),
        instruments: vec![
            dev_instrument("EURUSD", 5, "0.00001", "100000", "1.0", 10),
            dev_instrument("GBPUSD", 5, "0.00001", "100000", "1.0", 10),
            dev_instrument("USDJPY", 3, "0.001", "100000", "0.67", 10),
            dev_instrument("XAUUSD", 2, "0.01", "100", "1.0", 30),
        ],
    }
}

fn dev_instrument(
    symbol: &str,
    digits: i32,
    tick: &str,
    contract: &str,
    tick_value: &str,
    max_spread_ticks: u32,
) -> InstrumentConfig {
    InstrumentConfig {
        symbol: symbol.to_string(),
        description: String::new(),
        digits,
        point: tick.parse().expect("static decimal"),
        tick_size: tick.parse().expect("static decimal"),
        contract_size: contract.parse().expect("static decimal"),
        tick_value: tick_value.parse().expect("static decimal"),
        min_volume: "0.01".parse().expect("static decimal"),
        max_volume: "50".parse().expect("static decimal"),
        volume_step: "0.01".parse().expect("static decimal"),
        account_currency: "USD".to_string(),
        depth_available: false,
        max_spread_ticks: Some(max_spread_ticks),
        max_slippage_points: Some(20),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dev_config_is_valid() {
        dev_config().validate().expect("dev config must be valid");
    }

    #[test]
    fn duplicate_symbols_are_rejected() {
        let mut cfg = dev_config();
        cfg.instruments.push(cfg.instruments[0].clone());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("duplicate instrument"), "{err}");
    }

    #[test]
    fn zero_tick_size_is_rejected() {
        let mut cfg = dev_config();
        cfg.instruments[0].tick_size = Decimal::ZERO;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn the_shipped_configuration_is_valid_and_hardened() {
        let text = include_str!("../../../configs/default.toml");
        let cfg = Config::from_toml_str(text, "configs/default.toml")
            .expect("the shipped configuration must validate");
        assert!(
            !cfg.auth.allow_insecure_dev_secret,
            "the production configuration must not accept the development secret"
        );
        assert!(
            cfg.auth.shared_secret_fallback.is_none(),
            "the production configuration must not ship a fallback secret"
        );
        assert!(!cfg.wire.allow_non_loopback);
        assert!(cfg.wire.listen.starts_with("127.0.0.1:"));
        assert!(cfg.health.listen.starts_with("127.0.0.1:"));
    }

    #[test]
    fn a_non_loopback_listener_requires_an_explicit_opt_in() {
        let mut cfg = dev_config();
        cfg.wire.listen = "0.0.0.0:5555".to_string();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("not a loopback address"), "{err}");

        cfg.wire.allow_non_loopback = true;
        cfg.validate().expect("the opt-in makes the bind legal");
    }

    #[test]
    fn a_zero_idle_timeout_is_rejected() {
        let mut cfg = dev_config();
        cfg.wire.idle_timeout_ms = 0;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn an_acceptance_window_shorter_than_staleness_is_rejected() {
        let mut cfg = dev_config();
        cfg.quality.max_quote_age_ms = cfg.quality.stale_quote_ms - 1;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn insecure_secret_requires_explicit_opt_in() {
        let mut cfg = dev_config().auth;
        cfg.allow_insecure_dev_secret = false;
        cfg.shared_secret_env = "QUANT_TEST_UNSET_SECRET_VAR".to_string();
        assert!(matches!(
            cfg.resolve_secret(),
            Err(ConfigError::InsecureSecret { .. })
        ));
    }

    #[test]
    fn environment_wins_over_fallback() {
        std::env::set_var("QUANT_TEST_SECRET_OK", "from-env");
        let mut cfg = dev_config().auth;
        cfg.shared_secret_env = "QUANT_TEST_SECRET_OK".to_string();
        assert_eq!(cfg.resolve_secret().unwrap(), b"from-env".to_vec());
        std::env::remove_var("QUANT_TEST_SECRET_OK");
    }
}
