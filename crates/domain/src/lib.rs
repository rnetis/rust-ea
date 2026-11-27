//! Core domain types shared by every layer of the platform.
//!
//! Layering rule (PRD §26, final engineering principle):
//!   observation -> inference -> forecasting -> decision/execution
//! Each layer is independently testable and only depends on the layers below
//! it. This crate contains *types and interfaces only*: no I/O, no model code.

pub mod book;
pub mod ids;
pub mod instrument;
pub mod market;
pub mod price;
pub mod proposal;
pub mod traits;

pub use book::{BookError, L2Book};
pub use ids::{EventId, ProposalId, Symbol, SymbolError};
pub use instrument::{InstrumentSpec, SpecError};
pub use market::{
    Aggressor, BookLevel, BookSnapshot, BookStatus, FeedSource, MarketDataError, MarketEvent,
    MarketPayload, Quote, Trade,
};
pub use price::{PriceError, PriceScale, PriceTicks};
pub use proposal::{Action, ApprovedOrder, Direction, TradeProposal};
pub use traits::{
    AccountSnapshot, AccountState, DecisionInput, DecisionPolicy, ExecutionError, ExecutionGateway,
    ExecutionReport, FeatureCalculator, FeatureError, FeatureValue, ForecastDistribution,
    ForecastError, ForecastInput, Forecaster, Horizon, MarketState, RegimeDetector,
    RegimeDistribution, RegimeError, RiskAssessment, RiskError, RiskManager, TradeDecision,
};
