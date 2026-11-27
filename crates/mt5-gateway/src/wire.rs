//! Wire messages shared by the MQL5 gateway and the Rust backend.
//!
//! The JSON encoding (newline-delimited, `msg_type` tag) is what the EA speaks.
//! The protobuf encoding carries the same logical messages for production and
//! for archival. Both are generated from `proto/quant/v1/*.proto`.
//!
//! Decimal quantities are strings on the wire: a price must never be
//! round-tripped through a binary float on its way to an order.

use serde::{Deserialize, Serialize};

/// Version of the protocol. Bumped only for breaking changes.
pub const SCHEMA_VERSION: u32 = super::SCHEMA_VERSION;

/// Prefix included in the HMAC context so that a captured MAC cannot be
/// replayed against a different protocol version or purpose.
pub const AUTH_CONTEXT_PREFIX: &str = "QUANT1|";

/// Broker-provided contract specification, exactly as MT5 reported it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireSpec {
    pub symbol: String,
    pub digits: i32,
    pub point: String,
    pub tick_size: String,
    pub contract_size: String,
    pub tick_value: String,
    pub min_volume: String,
    pub max_volume: String,
    pub volume_step: String,
    pub account_currency: String,
    #[serde(default)]
    pub depth_available: bool,
    #[serde(default)]
    pub broker: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub captured_time_ns: i64,
}

/// One depth level. `side` is 0 for bid and 1 for ask.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireLevel {
    pub side: u8,
    pub level: u16,
    pub price: String,
    pub quantity: String,
}

/// Depth snapshot, including the explicit availability status.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireBookSnapshot {
    pub symbol: String,
    /// "AVAILABLE", "UNAVAILABLE", "STALE", "INCOMPLETE" or "RECOVERING".
    pub status: String,
    #[serde(default)]
    pub snapshot_id: u64,
    #[serde(default)]
    pub seq: Option<u64>,
    pub source_time_ns: i64,
    #[serde(default)]
    pub levels: Vec<WireLevel>,
}

/// Execution outcome reported back by the EA.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireExecutionReport {
    pub proposal_id: String,
    pub idempotency_key: String,
    #[serde(default)]
    pub mt5_order_ticket: u64,
    #[serde(default)]
    pub mt5_deal_ticket: u64,
    #[serde(default)]
    pub mt5_position_ticket: u64,
    #[serde(default)]
    pub requested_volume: String,
    #[serde(default)]
    pub filled_volume: String,
    #[serde(default)]
    pub executed_price: String,
    #[serde(default)]
    pub slippage_points: String,
    #[serde(default)]
    pub commission: String,
    /// "FILLED", "PARTIAL", "REJECTED", "EXPIRED" or "UNKNOWN".
    pub status: String,
    #[serde(default)]
    pub submitted_time_ns: i64,
    #[serde(default)]
    pub ack_time_ns: i64,
    #[serde(default)]
    pub fill_time_ns: i64,
    #[serde(default)]
    pub rejection_reason: String,
    #[serde(default)]
    pub return_code: i64,
}

/// Messages the gateway (EA) sends to the backend.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "msg_type", rename_all = "snake_case")]
pub enum ClientMsg {
    Hello {
        schema_version: u32,
        client_name: String,
        client_version: String,
        account_alias: String,
        /// Codec the client intends to use after the handshake.
        #[serde(default)]
        codec: String,
    },
    Auth {
        schema_version: u32,
        nonce_hex: String,
        hmac_sha256_hex: String,
    },
    SymbolSpec {
        schema_version: u32,
        spec: WireSpec,
    },
    Quote {
        schema_version: u32,
        symbol: String,
        bid: String,
        ask: String,
        #[serde(default)]
        last: Option<String>,
        #[serde(default)]
        bid_volume: Option<String>,
        #[serde(default)]
        ask_volume: Option<String>,
        #[serde(default)]
        tick_volume: Option<u64>,
        source_time_ns: i64,
        #[serde(default)]
        seq: Option<u64>,
    },
    BookSnapshot {
        schema_version: u32,
        snapshot: WireBookSnapshot,
    },
    BookUnavailable {
        schema_version: u32,
        symbol: String,
        reason: String,
        source_time_ns: i64,
    },
    Heartbeat {
        schema_version: u32,
        client_time_ns: i64,
        #[serde(default)]
        events_sent: u64,
        #[serde(default)]
        events_dropped: u64,
    },
    ExecutionReport {
        schema_version: u32,
        report: WireExecutionReport,
    },
    Bye {
        #[serde(default)]
        reason: Option<String>,
    },
}

impl ClientMsg {
    pub fn msg_type(&self) -> &'static str {
        match self {
            ClientMsg::Hello { .. } => "hello",
            ClientMsg::Auth { .. } => "auth",
            ClientMsg::SymbolSpec { .. } => "symbol_spec",
            ClientMsg::Quote { .. } => "quote",
            ClientMsg::BookSnapshot { .. } => "book_snapshot",
            ClientMsg::BookUnavailable { .. } => "book_unavailable",
            ClientMsg::Heartbeat { .. } => "heartbeat",
            ClientMsg::ExecutionReport { .. } => "execution_report",
            ClientMsg::Bye { .. } => "bye",
        }
    }

    pub fn schema_version(&self) -> u32 {
        match self {
            ClientMsg::Hello { schema_version, .. }
            | ClientMsg::Auth { schema_version, .. }
            | ClientMsg::SymbolSpec { schema_version, .. }
            | ClientMsg::Quote { schema_version, .. }
            | ClientMsg::BookSnapshot { schema_version, .. }
            | ClientMsg::BookUnavailable { schema_version, .. }
            | ClientMsg::Heartbeat { schema_version, .. }
            | ClientMsg::ExecutionReport { schema_version, .. } => *schema_version,
            // `bye` carries no schema version; it is only a courtesy close.
            ClientMsg::Bye { .. } => SCHEMA_VERSION,
        }
    }
}

/// Messages the backend sends to the gateway.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "msg_type", rename_all = "snake_case")]
pub enum ServerMsg {
    Challenge {
        schema_version: u32,
        nonce_hex: String,
        server_time_ns: i64,
    },
    AuthOk {
        schema_version: u32,
        session_id: String,
        server_time_ns: i64,
    },
    AuthFailed {
        reason: String,
        server_time_ns: i64,
    },
    Ack {
        ref_msg_type: String,
        #[serde(default)]
        ref_seq: Option<u64>,
        status: String,
        detail: String,
    },
    /// Only ever sent for an order the risk/approval layers already signed off.
    ExecutionRequest {
        schema_version: u32,
        proposal_id: String,
        idempotency_key: String,
        symbol: String,
        direction: String,
        volume: String,
        stop_loss: String,
        take_profit: String,
        deviation_points: u32,
        expires_at_ns: i64,
        proposal_hash: String,
    },
    ProtocolError {
        code: i32,
        message: String,
    },
    Ping {
        server_time_ns: i64,
    },
    Bye {
        reason: String,
    },
}

impl ServerMsg {
    pub fn msg_type(&self) -> &'static str {
        match self {
            ServerMsg::Challenge { .. } => "challenge",
            ServerMsg::AuthOk { .. } => "auth_ok",
            ServerMsg::AuthFailed { .. } => "auth_failed",
            ServerMsg::Ack { .. } => "ack",
            ServerMsg::ExecutionRequest { .. } => "execution_request",
            ServerMsg::ProtocolError { .. } => "protocol_error",
            ServerMsg::Ping { .. } => "ping",
            ServerMsg::Bye { .. } => "bye",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_tag_matches_the_documented_message_names() {
        let msg = ClientMsg::Quote {
            schema_version: 1,
            symbol: "EURUSD".to_string(),
            bid: "1.08500".to_string(),
            ask: "1.08502".to_string(),
            last: None,
            bid_volume: None,
            ask_volume: None,
            tick_volume: Some(3),
            source_time_ns: 1_795_780_000_123,
            seq: Some(100),
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("\"msg_type\":\"quote\""), "{json}");
        assert!(json.contains("\"bid\":\"1.08500\""), "{json}");
        let back: ClientMsg = serde_json::from_str(&json).unwrap();
        assert_eq!(back, msg);
    }

    #[test]
    fn optional_fields_may_be_absent_on_the_wire() {
        let json = r#"{"msg_type":"heartbeat","schema_version":1,"client_time_ns":5}"#;
        let msg: ClientMsg = serde_json::from_str(json).unwrap();
        assert!(matches!(msg, ClientMsg::Heartbeat { events_sent: 0, .. }));
    }

    #[test]
    fn server_messages_round_trip() {
        let msg = ServerMsg::AuthOk {
            schema_version: 1,
            session_id: "abc".to_string(),
            server_time_ns: 42,
        };
        let json = serde_json::to_string(&msg).unwrap();
        let back: ServerMsg = serde_json::from_str(&json).unwrap();
        assert_eq!(back, msg);
        assert_eq!(msg.msg_type(), "auth_ok");
    }
}
