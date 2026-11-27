//! Symbol and identifier newtypes.

use serde::{Deserialize, Serialize};

/// Instruments this platform is specified to trade.
pub const SUPPORTED_SYMBOLS: [&str; 4] = ["EURUSD", "GBPUSD", "USDJPY", "XAUUSD"];

/// An MT5 symbol, upper-cased and validated once at the boundary.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Symbol(String);

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum SymbolError {
    #[error("symbol must be 3 to 16 characters, got {0}")]
    Length(usize),
    #[error("symbol contains illegal characters: {0}")]
    Charset(String),
}

impl Symbol {
    pub fn new(raw: &str) -> Result<Self, SymbolError> {
        let s = raw.trim().to_ascii_uppercase();
        if s.len() < 3 || s.len() > 16 {
            return Err(SymbolError::Length(s.len()));
        }
        if !s
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_')
        {
            return Err(SymbolError::Charset(s));
        }
        Ok(Symbol(s))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether this symbol is one of the four specified instruments.
    pub fn is_supported(&self) -> bool {
        SUPPORTED_SYMBOLS.contains(&self.0.as_str())
    }
}

impl std::fmt::Display for Symbol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Monotonic per-process identifier for a recorded market event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EventId(pub u64);

impl std::fmt::Display for EventId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Identifier of a trade proposal (UUID v4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ProposalId(pub uuid::Uuid);

impl ProposalId {
    pub fn new() -> Self {
        Self(uuid::Uuid::new_v4())
    }

    pub fn as_uuid(&self) -> uuid::Uuid {
        self.0
    }
}

impl Default for ProposalId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::str::FromStr for ProposalId {
    type Err = uuid::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(uuid::Uuid::parse_str(s)?))
    }
}

impl std::fmt::Display for ProposalId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symbols_are_normalised() {
        assert_eq!(Symbol::new(" eurusd ").unwrap().as_str(), "EURUSD");
    }

    #[test]
    fn all_four_specified_instruments_are_supported() {
        for s in SUPPORTED_SYMBOLS {
            assert!(Symbol::new(s).unwrap().is_supported(), "{s}");
        }
        assert!(!Symbol::new("AUDCAD").unwrap().is_supported());
    }

    #[test]
    fn illegal_symbols_are_rejected() {
        assert!(Symbol::new("ab").is_err());
        assert!(Symbol::new("EUR USD").is_err());
    }
}
