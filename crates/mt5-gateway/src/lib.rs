//! MT5 gateway protocol: wire messages, framing codecs and authentication.
//!
//! The MQL5 Expert Advisor is a thin transport: it samples MT5, serialises
//! events and submits already-approved orders. No forecasting, sizing or risk
//! logic is permitted in the EA, and this crate cannot express such an order:
//! the only execution message it defines carries an `ApprovedOrder` identity
//! (proposal id + hash + idempotency key) that the server validates.

pub mod auth;
pub mod client;
pub mod codec;
pub mod proto_convert;
pub mod session;
pub mod sim;
pub mod wire;

pub use auth::{compute_hmac_hex, verify_hmac_hex, Authenticator};
pub use client::{GatewayClient, GatewayClientConfig};
pub use codec::{CodecError, FrameDecoder};
pub use session::{Session, SessionConfig, SessionError, SessionInfo};
pub use wire::{ClientMsg, ServerMsg, WireBookSnapshot, WireExecutionReport, WireLevel, WireSpec};

/// Version of the wire protocol implemented by this build.
pub const SCHEMA_VERSION: u32 = 1;
