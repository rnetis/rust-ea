//! Interfaces between the independent layers of the platform.
//!
//! The four responsibilities of PRD §26 map onto these traits:
//!   observation  -> `MarketEvent` (market module)
//!   inference    -> `FeatureCalculator`, `RegimeDetector`
//!   forecasting  -> `Forecaster`
//!   decision/risk/execution -> `DecisionPolicy`, `RiskManager`, `ExecutionGateway`
//!
//! The risk layer is deliberately *not* reachable from the forecasting layer:
//! a model can only produce a `ForecastDistribution`, never adjust a limit.

use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::book::L2Book;
use crate::ids::{ProposalId, Symbol};
use crate::instrument::InstrumentSpec;
use crate::market::Quote;
use crate::price::PriceTicks;
use crate::proposal::{Action, ApprovedOrder, Direction, TradeProposal};

/// The observed market state handed to inference layers.
#[derive(Debug, Clone)]
pub struct MarketState {
    pub symbol: Symbol,
    pub as_of_ns: i64,
    pub spec: InstrumentSpec,
    pub last_quote: Option<Quote>,
    pub book: Option<L2Book>,
}

/// Horizon identifiers. Prediction horizon is not holding duration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Horizon {
    H5,
    H15,
    H30,
    H60,
    H180,
    H300,
}

impl Horizon {
    pub const ALL: [Horizon; 6] = [
        Horizon::H5,
        Horizon::H15,
        Horizon::H30,
        Horizon::H60,
        Horizon::H180,
        Horizon::H300,
    ];

    pub fn seconds(self) -> u32 {
        match self {
            Horizon::H5 => 5,
            Horizon::H15 => 15,
            Horizon::H30 => 30,
            Horizon::H60 => 60,
            Horizon::H180 => 180,
            Horizon::H300 => 300,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Horizon::H5 => "FORECAST_5S",
            Horizon::H15 => "FORECAST_15S",
            Horizon::H30 => "FORECAST_30S",
            Horizon::H60 => "FORECAST_60S",
            Horizon::H180 => "FORECAST_180S",
            Horizon::H300 => "FORECAST_300S",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum FeatureError {
    #[error("insufficient data for feature `{feature}`: need {needed}, have {have}")]
    InsufficientData {
        feature: String,
        needed: usize,
        have: usize,
    },
    #[error("feature `{feature}` is unavailable: {reason}")]
    Unavailable { feature: String, reason: String },
    #[error("invalid input to feature `{feature}`: {reason}")]
    InvalidInput { feature: String, reason: String },
}

/// A single calculated feature, with the provenance required by PRD §8.5.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FeatureValue {
    pub name: String,
    pub value: f64,
    pub valid: bool,
    pub quality_score: f64,
    pub as_of_ns: i64,
    pub window_length: Option<u64>,
    pub embedding_dimension: Option<u32>,
    pub delay: Option<u32>,
}

impl FeatureValue {
    pub fn invalid(name: impl Into<String>, reason: impl Into<String>, as_of_ns: i64) -> Self {
        let _ = reason.into();
        Self {
            name: name.into(),
            value: f64::NAN,
            valid: false,
            quality_score: 0.0,
            as_of_ns,
            window_length: None,
            embedding_dimension: None,
            delay: None,
        }
    }
}

pub trait FeatureCalculator: Send + Sync {
    fn name(&self) -> &'static str;
    fn version(&self) -> &'static str;
    fn calculate(&self, state: &MarketState) -> Result<FeatureValue, FeatureError>;
}

#[derive(Debug, Clone)]
pub struct ForecastInput {
    pub state: MarketState,
    pub horizon: Horizon,
    pub features: BTreeMap<String, f64>,
    pub feature_version: String,
}

#[derive(Debug, thiserror::Error)]
pub enum ForecastError {
    #[error("model {0} is not loaded")]
    ModelUnavailable(String),
    #[error("feature vector is outside the validated domain: {0}")]
    OutOfDomain(String),
    #[error("inference failed: {0}")]
    Inference(String),
}

/// Full conditional distribution outputs for one horizon (PRD §10.1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForecastDistribution {
    pub horizon: Horizon,
    pub probability_up: f64,
    pub probability_down: f64,
    pub probability_neutral: f64,
    pub expected_return: f64,
    pub return_variance: f64,
    pub quantile_05: f64,
    pub quantile_25: f64,
    pub quantile_50: f64,
    pub quantile_75: f64,
    pub quantile_95: f64,
    pub expected_mfe: f64,
    pub expected_mae: f64,
    pub probability_tp: f64,
    pub probability_sl: f64,
    pub expected_holding_time_s: u64,
    pub uncertainty: f64,
    pub model_version: String,
    pub feature_version: String,
    pub calibration_version: String,
    pub as_of_ns: i64,
}

impl ForecastDistribution {
    /// Structural validation. A forecast that fails these checks must never
    /// reach the decision engine.
    pub fn validate(&self) -> Result<(), ForecastError> {
        let probs = [
            self.probability_up,
            self.probability_down,
            self.probability_neutral,
        ];
        if probs.iter().any(|p| !p.is_finite() || *p < 0.0 || *p > 1.0) {
            return Err(ForecastError::Inference(
                "probabilities outside [0,1]".to_string(),
            ));
        }
        if (probs.iter().sum::<f64>() - 1.0).abs() > 1e-6 {
            return Err(ForecastError::Inference(
                "probabilities do not sum to one".to_string(),
            ));
        }
        if !(self.return_variance.is_finite() && self.return_variance >= 0.0) {
            return Err(ForecastError::Inference(
                "return variance must be finite and non-negative".to_string(),
            ));
        }
        let q = [
            self.quantile_05,
            self.quantile_25,
            self.quantile_50,
            self.quantile_75,
            self.quantile_95,
        ];
        if q.windows(2).any(|w| w[1] < w[0]) {
            return Err(ForecastError::Inference(
                "quantiles are not monotone".to_string(),
            ));
        }
        if !self.uncertainty.is_finite() || self.uncertainty < 0.0 {
            return Err(ForecastError::Inference(
                "uncertainty must be finite and non-negative".to_string(),
            ));
        }
        Ok(())
    }
}

pub trait Forecaster: Send + Sync {
    fn model_id(&self) -> &str;
    fn predict(&self, input: &ForecastInput) -> Result<ForecastDistribution, ForecastError>;
}

/// Latent market states (PRD §9).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Regime {
    BullishTrend,
    BearishTrend,
    Sideways,
    VolatilityExpansion,
    VolatilityContraction,
    LiquidityStress,
    Transition,
}

impl Regime {
    pub const ALL: [Regime; 7] = [
        Regime::BullishTrend,
        Regime::BearishTrend,
        Regime::Sideways,
        Regime::VolatilityExpansion,
        Regime::VolatilityContraction,
        Regime::LiquidityStress,
        Regime::Transition,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Regime::BullishTrend => "BULLISH_TREND",
            Regime::BearishTrend => "BEARISH_TREND",
            Regime::Sideways => "SIDEWAYS",
            Regime::VolatilityExpansion => "VOLATILITY_EXPANSION",
            Regime::VolatilityContraction => "VOLATILITY_CONTRACTION",
            Regime::LiquidityStress => "LIQUIDITY_STRESS",
            Regime::Transition => "TRANSITION",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RegimeError {
    #[error("regime probabilities are invalid: {0}")]
    Invalid(String),
}

/// A probability distribution over regimes, never a hard label.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RegimeDistribution {
    pub probabilities: BTreeMap<String, f64>,
    pub as_of_ns: i64,
    pub model_version: String,
}

impl RegimeDistribution {
    pub fn new(probabilities: BTreeMap<String, f64>, as_of_ns: i64, model_version: String) -> Self {
        Self {
            probabilities,
            as_of_ns,
            model_version,
        }
    }

    pub fn validate(&self, tolerance: f64) -> Result<(), RegimeError> {
        if self.probabilities.is_empty() {
            return Err(RegimeError::Invalid("no states".to_string()));
        }
        let mut sum = 0.0;
        for (state, p) in &self.probabilities {
            if !p.is_finite() || *p < 0.0 || *p > 1.0 {
                return Err(RegimeError::Invalid(format!("{state}={p}")));
            }
            sum += p;
        }
        if (sum - 1.0).abs() > tolerance {
            return Err(RegimeError::Invalid(format!("sum={sum}")));
        }
        Ok(())
    }

    /// Most probable state and its probability.
    pub fn mode(&self) -> Option<(&str, f64)> {
        self.probabilities
            .iter()
            .max_by(|a, b| a.1.partial_cmp(b.1).unwrap_or(std::cmp::Ordering::Equal))
            .map(|(k, v)| (k.as_str(), *v))
    }

    pub fn probability_of(&self, state: &str) -> f64 {
        self.probabilities.get(state).copied().unwrap_or(0.0)
    }
}

pub trait RegimeDetector: Send + Sync {
    fn detect(&self, state: &MarketState) -> Result<RegimeDistribution, RegimeError>;
}

#[derive(Debug, Clone)]
pub struct DecisionInput {
    pub state: MarketState,
    pub forecast: ForecastDistribution,
    pub regime: RegimeDistribution,
    pub account: AccountState,
    pub features: BTreeMap<String, f64>,
}

#[derive(Debug, thiserror::Error)]
pub enum DecisionError {
    #[error("decision input is invalid: {0}")]
    Invalid(String),
}

/// Long / short / wait, with the utility that justified it (PRD §12).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TradeDecision {
    pub action: Action,
    pub expected_utility: f64,
    pub reason_codes: Vec<String>,
    pub as_of_ns: i64,
}

pub trait DecisionPolicy: Send + Sync {
    fn evaluate(&self, input: &DecisionInput) -> Result<TradeDecision, DecisionError>;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountState {
    pub account_alias: String,
    pub currency: String,
    pub balance: Decimal,
    pub equity: Decimal,
    pub free_margin: Decimal,
    pub open_positions: u32,
    pub open_risk: Decimal,
    pub daily_realized_pnl: Decimal,
    pub daily_unrealized_pnl: Decimal,
    pub consecutive_losses: u32,
    pub trading_allowed: bool,
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum RiskError {
    #[error("risk engine rejected the proposal: {0}")]
    Rejected(String),
    #[error("account state is unusable: {0}")]
    BadAccountState(String),
    #[error("position sizing failed: {0}")]
    Sizing(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RiskAssessment {
    pub approved: bool,
    pub reasons: Vec<String>,
    pub original_volume: Decimal,
    pub approved_volume: Decimal,
    pub risk_amount: Decimal,
    pub risk_percentage: Decimal,
    pub stop_distance_ticks: i64,
}

pub trait RiskManager: Send + Sync {
    fn validate(
        &self,
        proposal: &TradeProposal,
        account: &AccountState,
    ) -> Result<RiskAssessment, RiskError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExecutionStatus {
    Filled,
    Partial,
    Rejected,
    Expired,
    Unknown,
}

impl ExecutionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            ExecutionStatus::Filled => "FILLED",
            ExecutionStatus::Partial => "PARTIAL",
            ExecutionStatus::Rejected => "REJECTED",
            ExecutionStatus::Expired => "EXPIRED",
            ExecutionStatus::Unknown => "UNKNOWN",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecutionReport {
    pub proposal_id: ProposalId,
    pub idempotency_key: String,
    pub status: ExecutionStatus,
    pub mt5_order_ticket: Option<u64>,
    pub mt5_deal_ticket: Option<u64>,
    pub mt5_position_ticket: Option<u64>,
    pub filled_volume: Decimal,
    pub executed_price: Option<PriceTicks>,
    pub slippage_ticks: Option<i64>,
    pub commission: Decimal,
    pub rejection_reason: Option<String>,
    pub return_code: i64,
    pub submitted_time_ns: Option<i64>,
    pub ack_time_ns: Option<i64>,
    pub fill_time_ns: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountSnapshot {
    pub account_alias: String,
    pub balance: Decimal,
    pub equity: Decimal,
    pub margin: Decimal,
    pub free_margin: Decimal,
    pub positions: Vec<PositionSnapshot>,
    pub captured_time_ns: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PositionSnapshot {
    pub ticket: u64,
    pub symbol: Symbol,
    pub direction: Direction,
    pub volume: Decimal,
    pub open_price: PriceTicks,
    pub stop_loss: Option<PriceTicks>,
    pub take_profit: Option<PriceTicks>,
    pub unrealized_pnl: Decimal,
}

#[derive(Debug, thiserror::Error)]
pub enum ExecutionError {
    #[error("gateway transport failure: {0}")]
    Transport(String),
    #[error("broker rejected the order: {0}")]
    Rejected(String),
    #[error("execution request timed out")]
    Timeout,
    #[error("execution gateway is not authenticated")]
    NotAuthorized,
    #[error("duplicate submission for idempotency key {0}")]
    Duplicate(String),
    #[error("bad request: {0}")]
    BadRequest(String),
}

/// Accepts *only* an approved order. There is no method taking a forecast.
#[async_trait::async_trait]
pub trait ExecutionGateway: Send + Sync {
    async fn submit(&self, request: ApprovedOrder) -> Result<ExecutionReport, ExecutionError>;
    async fn cancel(&self, order_id: u64) -> Result<(), ExecutionError>;
    async fn reconcile(&self) -> Result<AccountSnapshot, ExecutionError>;
}
