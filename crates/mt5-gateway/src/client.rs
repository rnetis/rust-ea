//! Client used by the simulated gateway, the replay harness and tests.
//!
//! It performs the same handshake the MQL5 EA performs, so anything that works
//! here works against the real gateway.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use quant_common::config::WireCodec;
use quant_common::time::now_wall_ns;

use crate::auth::compute_hmac_hex;
use crate::codec::{decode_server_payload, encode_server_msg, FrameDecoder};
use crate::proto_convert::client_msg_to_envelope;
use crate::wire::{
    ClientMsg, ServerMsg, WireBookSnapshot, WireExecutionReport, WireSpec, SCHEMA_VERSION,
};

#[derive(Debug, Clone)]
pub struct GatewayClientConfig {
    pub peer: SocketAddr,
    pub secret: Vec<u8>,
    pub codec: WireCodec,
    pub account_alias: String,
    pub client_name: String,
    pub client_version: String,
    pub timeout: Duration,
}

impl GatewayClientConfig {
    pub fn dev(peer: SocketAddr, secret: impl Into<Vec<u8>>) -> Self {
        Self {
            peer,
            secret: secret.into(),
            codec: WireCodec::Json,
            account_alias: "acct-dev".to_string(),
            client_name: "QuantGateway.mq5".to_string(),
            client_version: "1.0.0".to_string(),
            timeout: Duration::from_secs(5),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("codec error: {0}")]
    Codec(#[from] crate::codec::CodecError),
    #[error("handshake failed: {0}")]
    Handshake(String),
    #[error("timeout waiting for {0}")]
    Timeout(&'static str),
    #[error("server closed the connection")]
    Closed,
    #[error("unexpected server message: {0}")]
    Unexpected(String),
}

pub struct GatewayClient {
    stream: TcpStream,
    codec: WireCodec,
    decoder: FrameDecoder,
    pending: VecDeque<ServerMsg>,
    seq: u64,
    session_id: String,
}

impl GatewayClient {
    /// Connect and complete the authenticated handshake.
    pub async fn connect(cfg: &GatewayClientConfig) -> Result<Self, ClientError> {
        let stream = tokio::time::timeout(cfg.timeout, TcpStream::connect(cfg.peer))
            .await
            .map_err(|_| ClientError::Timeout("connect"))??;
        let _ = stream.set_nodelay(true);

        let mut client = Self {
            stream,
            codec: cfg.codec,
            decoder: FrameDecoder::new(cfg.codec, 1 << 20),
            pending: VecDeque::new(),
            seq: 0,
            session_id: String::new(),
        };

        client
            .send(&ClientMsg::Hello {
                schema_version: SCHEMA_VERSION,
                client_name: cfg.client_name.clone(),
                client_version: cfg.client_version.clone(),
                account_alias: cfg.account_alias.clone(),
                codec: cfg.codec.as_str().to_string(),
            })
            .await?;

        let challenge = match client.recv_timeout(cfg.timeout, "challenge").await? {
            ServerMsg::Challenge { nonce_hex, .. } => nonce_hex,
            ServerMsg::ProtocolError { message, .. } => {
                return Err(ClientError::Handshake(message))
            }
            other => {
                return Err(ClientError::Unexpected(other.msg_type().to_string()));
            }
        };

        let mac = compute_hmac_hex(&cfg.secret, &challenge);
        client
            .send(&ClientMsg::Auth {
                schema_version: SCHEMA_VERSION,
                nonce_hex: challenge,
                hmac_sha256_hex: mac,
            })
            .await?;

        match client.recv_timeout(cfg.timeout, "auth_ok").await? {
            ServerMsg::AuthOk { session_id, .. } => {
                client.session_id = session_id;
                Ok(client)
            }
            ServerMsg::AuthFailed { reason, .. } => Err(ClientError::Handshake(reason)),
            other => Err(ClientError::Unexpected(other.msg_type().to_string())),
        }
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub async fn send(&mut self, msg: &ClientMsg) -> Result<(), ClientError> {
        let bytes = match self.codec {
            WireCodec::Json => {
                let mut b = serde_json::to_vec(msg).map_err(|e| {
                    ClientError::Codec(crate::codec::CodecError::Json(e.to_string()))
                })?;
                b.push(b'\n');
                b
            }
            WireCodec::Protobuf => {
                let env = client_msg_to_envelope(msg);
                let mut b = Vec::with_capacity(256);
                let len = prost::Message::encoded_len(&env);
                b.extend_from_slice(&(len as u32).to_be_bytes());
                prost::Message::encode(&env, &mut b).map_err(|e| {
                    ClientError::Codec(crate::codec::CodecError::Protobuf(e.to_string()))
                })?;
                b
            }
        };
        self.stream.write_all(&bytes).await?;
        self.stream.flush().await?;
        Ok(())
    }

    pub async fn send_spec(&mut self, spec: &WireSpec) -> Result<(), ClientError> {
        self.send(&ClientMsg::SymbolSpec {
            schema_version: SCHEMA_VERSION,
            spec: spec.clone(),
        })
        .await
    }

    /// Send a quote.
    ///
    /// The sequence number is supplied by the caller, per `(symbol, stream)`:
    /// a client-side counter shared between instruments (or reset on reconnect)
    /// produces exactly the gaps and duplicates the sequencer exists to detect.
    pub async fn send_quote(
        &mut self,
        symbol: &str,
        bid: &str,
        ask: &str,
        source_time_ns: i64,
        seq: u64,
        tick_volume: Option<u64>,
    ) -> Result<(), ClientError> {
        self.seq = seq;
        self.send(&ClientMsg::Quote {
            schema_version: SCHEMA_VERSION,
            symbol: symbol.to_string(),
            bid: bid.to_string(),
            ask: ask.to_string(),
            last: None,
            bid_volume: None,
            ask_volume: None,
            tick_volume,
            source_time_ns,
            seq: Some(seq),
        })
        .await
    }

    pub async fn send_book(&mut self, snapshot: &WireBookSnapshot) -> Result<(), ClientError> {
        self.send(&ClientMsg::BookSnapshot {
            schema_version: SCHEMA_VERSION,
            snapshot: snapshot.clone(),
        })
        .await
    }

    pub async fn send_book_unavailable(
        &mut self,
        symbol: &str,
        reason: &str,
        source_time_ns: i64,
    ) -> Result<(), ClientError> {
        self.send(&ClientMsg::BookUnavailable {
            schema_version: SCHEMA_VERSION,
            symbol: symbol.to_string(),
            reason: reason.to_string(),
            source_time_ns,
        })
        .await
    }

    pub async fn send_heartbeat(&mut self, events_sent: u64) -> Result<(), ClientError> {
        self.send(&ClientMsg::Heartbeat {
            schema_version: SCHEMA_VERSION,
            client_time_ns: now_wall_ns(),
            events_sent,
            events_dropped: 0,
        })
        .await
    }

    pub async fn send_execution_report(
        &mut self,
        report: &WireExecutionReport,
    ) -> Result<(), ClientError> {
        self.send(&ClientMsg::ExecutionReport {
            schema_version: SCHEMA_VERSION,
            report: report.clone(),
        })
        .await
    }

    /// Next server message, or `None` on clean close.
    pub async fn recv(&mut self) -> Result<Option<ServerMsg>, ClientError> {
        if let Some(msg) = self.pending.pop_front() {
            return Ok(Some(msg));
        }
        let mut buf = [0u8; 16 * 1024];
        loop {
            if let Some(payload) = self.decoder.next_payload()? {
                if payload.is_empty() {
                    continue;
                }
                let msg = decode_server_payload(self.codec, &payload)?;
                return Ok(Some(msg));
            }
            let n = self.stream.read(&mut buf).await?;
            if n == 0 {
                return Ok(None);
            }
            self.decoder.push(&buf[..n])?;
        }
    }

    async fn recv_timeout(
        &mut self,
        timeout: Duration,
        what: &'static str,
    ) -> Result<ServerMsg, ClientError> {
        match tokio::time::timeout(timeout, self.recv()).await {
            Ok(Ok(Some(msg))) => Ok(msg),
            Ok(Ok(None)) => Err(ClientError::Closed),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(ClientError::Timeout(what)),
        }
    }

    /// Encode a server message using the client's codec (test helper).
    pub fn encode_for_test(codec: WireCodec, msg: &ServerMsg) -> Vec<u8> {
        encode_server_msg(codec, msg).expect("encodes")
    }
}
