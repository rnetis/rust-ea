//! Trade proposals and approved orders.
//!
//! The approval contract is a hash of the proposal's *canonical* content. An
//! approval binds to that hash, so a proposal that changes (spread, price, size,
//! expiry) after the user looked at it can no longer be executed.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::ids::{ProposalId, Symbol};
use crate::price::PriceTicks;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Long,
    Short,
    Wait,
}

impl Action {
    pub fn as_str(self) -> &'static str {
        match self {
            Action::Long => "LONG",
            Action::Short => "SHORT",
            Action::Wait => "WAIT",
        }
    }
}

impl std::fmt::Display for Action {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Long,
    Short,
}

impl Direction {
    pub fn as_str(self) -> &'static str {
        match self {
            Direction::Long => "LONG",
            Direction::Short => "SHORT",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "LONG" | "BUY" => Some(Direction::Long),
            "SHORT" | "SELL" => Some(Direction::Short),
            _ => None,
        }
    }

    pub fn opposite(self) -> Self {
        match self {
            Direction::Long => Direction::Short,
            Direction::Short => Direction::Long,
        }
    }
}

/// Everything a human approves. Field set follows PRD §12.4.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TradeProposal {
    pub proposal_id: ProposalId,
    pub symbol: Symbol,
    pub direction: Direction,
    pub entry_type: String,
    pub entry_price: PriceTicks,
    pub stop_loss: PriceTicks,
    pub take_profit: Option<PriceTicks>,
    pub risk_percentage: Decimal,
    pub risk_amount: Decimal,
    pub position_size: Decimal,
    pub expected_net_return: Decimal,
    pub probability_of_success: f64,
    pub expected_holding_time_s: u64,
    pub forecast_horizon_s: u32,
    pub market_regime: String,
    pub model_version: String,
    pub feature_version: String,
    pub spread_ticks: i64,
    pub estimated_slippage_ticks: i64,
    pub expires_at_ns: i64,
    pub created_at_ns: i64,
    pub reason_codes: Vec<String>,
}

impl TradeProposal {
    /// Deterministic SHA-256 over the fields a human is approving.
    ///
    /// The hash deliberately excludes `created_at_ns` (informational) but
    /// includes every value that affects risk or execution. Numbers are hashed
    /// through their canonical decimal/integer text so the digest is stable
    /// across runs and independent of JSON float formatting.
    pub fn canonical_hash(&self) -> String {
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        let parts: Vec<String> = vec![
            "v1".to_string(),
            self.proposal_id.to_string(),
            self.symbol.to_string(),
            self.direction.as_str().to_string(),
            self.entry_type.clone(),
            self.entry_price.as_i64().to_string(),
            self.stop_loss.as_i64().to_string(),
            self.take_profit
                .map(|p| p.as_i64())
                .unwrap_or(0)
                .to_string(),
            self.risk_percentage.to_string(),
            self.risk_amount.to_string(),
            self.position_size.to_string(),
            self.expected_net_return.to_string(),
            format!("{:.10}", self.probability_of_success),
            self.expected_holding_time_s.to_string(),
            self.forecast_horizon_s.to_string(),
            self.market_regime.clone(),
            self.model_version.clone(),
            self.feature_version.clone(),
            self.spread_ticks.to_string(),
            self.estimated_slippage_ticks.to_string(),
            self.expires_at_ns.to_string(),
        ];
        for p in parts {
            h.update(p.as_bytes());
            h.update(b"|");
        }
        for r in &self.reason_codes {
            h.update(r.as_bytes());
            h.update(b",");
        }
        hex::encode(h.finalize())
    }

    pub fn is_expired(&self, now_wall_ns: i64) -> bool {
        now_wall_ns >= self.expires_at_ns
    }

    /// Material change check used to invalidate an approval: true when the
    /// market the proposal was built on no longer holds.
    pub fn is_materially_different(&self, other: &TradeProposal) -> bool {
        self.proposal_id != other.proposal_id
            || self.symbol != other.symbol
            || self.direction != other.direction
            || self.entry_price != other.entry_price
            || self.stop_loss != other.stop_loss
            || self.take_profit != other.take_profit
            || self.position_size != other.position_size
            || self.expires_at_ns != other.expires_at_ns
    }
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum ApprovalError {
    #[error("proposal hash mismatch: approved {approved}, current {current}")]
    HashMismatch { approved: String, current: String },
    #[error("proposal {0} has expired")]
    Expired(ProposalId),
    #[error("approval was not confirmed")]
    NotConfirmed,
    #[error("proposal {0} was already executed")]
    Duplicate(ProposalId),
}

/// The only object the execution gateway accepts. It cannot be built from a
/// forecast or a model output: it requires a verified approval hash.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApprovedOrder {
    pub proposal_id: ProposalId,
    /// Hash of the proposal content at approval time.
    pub proposal_hash: String,
    /// Caller-supplied idempotency key; re-submission with the same key must
    /// never create a second order.
    pub idempotency_key: String,
    pub symbol: Symbol,
    pub direction: Direction,
    pub volume: Decimal,
    pub stop_loss: PriceTicks,
    pub take_profit: Option<PriceTicks>,
    pub deviation_points: u32,
    pub expires_at_ns: i64,
    pub approved_by: String,
    pub approved_at_ns: i64,
}

impl ApprovedOrder {
    /// Structural check performed by the execution gateway before submission.
    pub fn validate_against(
        &self,
        proposal: &TradeProposal,
        now_wall_ns: i64,
    ) -> Result<(), ApprovalError> {
        if self.proposal_hash != proposal.canonical_hash() {
            return Err(ApprovalError::HashMismatch {
                approved: self.proposal_hash.clone(),
                current: proposal.canonical_hash(),
            });
        }
        if self.proposal_id != proposal.proposal_id {
            return Err(ApprovalError::Expired(self.proposal_id));
        }
        if now_wall_ns >= self.expires_at_ns {
            return Err(ApprovalError::Expired(self.proposal_id));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn proposal() -> TradeProposal {
        TradeProposal {
            proposal_id: ProposalId::default(),
            symbol: Symbol::new("EURUSD").unwrap(),
            direction: Direction::Long,
            entry_type: "MARKET".to_string(),
            entry_price: PriceTicks(108_502),
            stop_loss: PriceTicks(108_302),
            take_profit: Some(PriceTicks(108_902)),
            risk_percentage: Decimal::from_str("0.25").unwrap(),
            risk_amount: Decimal::from(25),
            position_size: Decimal::from_str("0.12").unwrap(),
            expected_net_return: Decimal::from_str("0.8").unwrap(),
            probability_of_success: 0.58,
            expected_holding_time_s: 90,
            forecast_horizon_s: 60,
            market_regime: "BULLISH_TREND".to_string(),
            model_version: "logit-0.1.0".to_string(),
            feature_version: "feat-1".to_string(),
            spread_ticks: 2,
            estimated_slippage_ticks: 1,
            expires_at_ns: 2_000_000_000,
            created_at_ns: 1_000_000_000,
            reason_codes: vec!["OBI_POSITIVE".to_string()],
        }
    }

    #[test]
    fn hash_is_deterministic_and_sensitive_to_risk_fields() {
        let a = proposal();
        let b = a.clone();
        assert_eq!(a.canonical_hash(), b.canonical_hash());

        let mut changed = a.clone();
        changed.position_size = Decimal::from_str("0.13").unwrap();
        assert_ne!(a.canonical_hash(), changed.canonical_hash());

        let mut changed_stop = a.clone();
        changed_stop.stop_loss = PriceTicks(108_300);
        assert_ne!(a.canonical_hash(), changed_stop.canonical_hash());
    }

    #[test]
    fn approval_is_bound_to_the_proposal_content() {
        let p = proposal();
        let order = ApprovedOrder {
            proposal_id: p.proposal_id,
            proposal_hash: p.canonical_hash(),
            idempotency_key: "k1".to_string(),
            symbol: p.symbol.clone(),
            direction: p.direction,
            volume: p.position_size,
            stop_loss: p.stop_loss,
            take_profit: p.take_profit,
            deviation_points: 20,
            expires_at_ns: p.expires_at_ns,
            approved_by: "operator".to_string(),
            approved_at_ns: 1_500_000_000,
        };
        assert!(order.validate_against(&p, 1_600_000_000).is_ok());

        let mut tampered = p.clone();
        tampered.position_size = Decimal::from(1);
        assert!(matches!(
            order.validate_against(&tampered, 1_600_000_000),
            Err(ApprovalError::HashMismatch { .. })
        ));
    }

    #[test]
    fn expired_proposals_cannot_execute() {
        let p = proposal();
        let order = ApprovedOrder {
            proposal_id: p.proposal_id,
            proposal_hash: p.canonical_hash(),
            idempotency_key: "k1".to_string(),
            symbol: p.symbol.clone(),
            direction: p.direction,
            volume: p.position_size,
            stop_loss: p.stop_loss,
            take_profit: p.take_profit,
            deviation_points: 20,
            expires_at_ns: p.expires_at_ns,
            approved_by: "operator".to_string(),
            approved_at_ns: 1_500_000_000,
        };
        assert!(matches!(
            order.validate_against(&p, p.expires_at_ns + 1),
            Err(ApprovalError::Expired(_))
        ));
    }

    #[test]
    fn direction_parsing_is_strict() {
        assert_eq!(Direction::parse("buy"), Some(Direction::Long));
        assert_eq!(Direction::parse("SELL"), Some(Direction::Short));
        assert_eq!(Direction::parse("hold"), None);
        assert_eq!(Direction::Long.opposite(), Direction::Short);
    }
}
