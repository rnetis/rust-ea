//! Server-side session: codec detection, handshake and authenticated streaming.
//!
//! The transport is deliberately dumb: TCP on loopback, no external exposure.
//! Every message the EA sends is decoded here and handed to the caller as a
//! [`ClientMsg`]; nothing is interpreted as an order in this layer.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use quant_common::config::WireCodec;
use quant_common::time::now_wall_ns;

use crate::auth::{AuthOutcome, Authenticator};
use crate::codec::{encode_server_msg, CodecError, FrameDecoder};
use crate::wire::{ClientMsg, ServerMsg, SCHEMA_VERSION};

#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("codec error: {0}")]
    Codec(#[from] CodecError),
    #[error("handshake timed out")]
    HandshakeTimeout,
    #[error("connection closed during handshake")]
    Closed,
    #[error("expected {expected} during handshake, got {got}")]
    Unexpected { expected: &'static str, got: String },
    #[error("protocol version {0} is not supported")]
    UnsupportedVersion(u32),
    #[error("authentication failed: {0}")]
    Auth(String),
    #[error("protocol violation: {0}")]
    Protocol(String),
}

/// Handshake and stream limits.
#[derive(Clone)]
pub struct SessionConfig {
    pub auth: Authenticator,
    pub max_frame_bytes: usize,
    pub handshake_timeout: Duration,
    pub idle_timeout: Duration,
}

/// What the backend learned about the connected gateway.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionInfo {
    pub peer: SocketAddr,
    pub account_alias: String,
    pub client_name: String,
    pub client_version: String,
    pub codec: WireCodec,
    pub session_id: String,
    pub authenticated_at_ns: i64,
}

/// An authenticated gateway connection.
pub struct Session {
    stream: TcpStream,
    decoder: FrameDecoder,
    idle_timeout: Duration,
    info: SessionInfo,
    messages_received: u64,
}

impl Session {
    /// Accept a connection: detect codec, read `hello`, challenge, verify.
    pub async fn accept(
        mut stream: TcpStream,
        config: SessionConfig,
    ) -> Result<Self, SessionError> {
        let _ = stream.set_nodelay(true);
        let peer = stream.peer_addr()?;

        // Codec detection: a JSON object starts with `{`; anything else is a
        // protobuf length prefix. Detection happens on the first byte so the
        // EA needs no negotiation round-trip.
        let mut first = [0u8; 1];
        let n = tokio::time::timeout(config.handshake_timeout, stream.read(&mut first))
            .await
            .map_err(|_| SessionError::HandshakeTimeout)??;
        if n == 0 {
            return Err(SessionError::Closed);
        }
        let codec = if first[0] == b'{' {
            WireCodec::Json
        } else {
            WireCodec::Protobuf
        };
        let mut decoder = FrameDecoder::new(codec, config.max_frame_bytes);
        decoder.push(&first)?;

        let hello = next_with_timeout(&mut stream, &mut decoder, config.handshake_timeout).await?;
        let (account_alias, client_name, client_version, declared_codec) = match hello {
            ClientMsg::Hello {
                schema_version,
                client_name,
                client_version,
                account_alias,
                codec: declared_codec,
            } => {
                if schema_version != SCHEMA_VERSION {
                    let _ = send(
                        &mut stream,
                        codec,
                        &ServerMsg::ProtocolError {
                            code: 426,
                            message: format!(
                                "unsupported schema_version {schema_version}, expected {SCHEMA_VERSION}"
                            ),
                        },
                    )
                    .await;
                    return Err(SessionError::UnsupportedVersion(schema_version));
                }
                (account_alias, client_name, client_version, declared_codec)
            }
            other => {
                return Err(SessionError::Unexpected {
                    expected: "hello",
                    got: other.msg_type().to_string(),
                })
            }
        };
        if let Some(declared) = WireCodec::parse(&declared_codec) {
            if declared != codec {
                tracing::warn!(
                    %peer,
                    detected = %codec,
                    declared = %declared,
                    "client declared a different codec than its framing; using detected"
                );
            }
        }

        // Challenge / response with a bounded number of attempts.
        let mut attempts = 0u32;
        let mut last_failure: Option<AuthOutcome> = None;
        loop {
            attempts += 1;
            let challenge = config.auth.issue_challenge(now_wall_ns());
            send(
                &mut stream,
                codec,
                &ServerMsg::Challenge {
                    schema_version: SCHEMA_VERSION,
                    nonce_hex: challenge.nonce_hex.clone(),
                    server_time_ns: now_wall_ns(),
                },
            )
            .await?;

            let response = match next_with_timeout(
                &mut stream,
                &mut decoder,
                config.handshake_timeout,
            )
            .await
            {
                Ok(response) => response,
                Err(err) => {
                    // A client that vanishes immediately after a rejected MAC is
                    // still an authentication failure worth counting.
                    return Err(match last_failure {
                        Some(outcome) => SessionError::Auth(outcome.as_str().to_string()),
                        None => err,
                    });
                }
            };
            let (nonce_hex, mac_hex) = match response {
                ClientMsg::Auth {
                    nonce_hex,
                    hmac_sha256_hex,
                    ..
                } => (nonce_hex, hmac_sha256_hex),
                other => {
                    return Err(SessionError::Unexpected {
                        expected: "auth",
                        got: other.msg_type().to_string(),
                    })
                }
            };

            match config
                .auth
                .verify(&challenge, &nonce_hex, &mac_hex, now_wall_ns())
            {
                AuthOutcome::Ok => break,
                outcome => {
                    last_failure = Some(outcome);
                    let exhausted = attempts >= config.auth.max_attempts();
                    let _ = send(
                        &mut stream,
                        codec,
                        &ServerMsg::AuthFailed {
                            reason: outcome.as_str().to_string(),
                            server_time_ns: now_wall_ns(),
                        },
                    )
                    .await;
                    if exhausted {
                        return Err(SessionError::Auth(outcome.as_str().to_string()));
                    }
                }
            }
        }

        let session_id = format!("sess-{}", hex::encode(random_bytes_8()));
        let authenticated_at_ns = now_wall_ns();
        send(
            &mut stream,
            codec,
            &ServerMsg::AuthOk {
                schema_version: SCHEMA_VERSION,
                session_id: session_id.clone(),
                server_time_ns: authenticated_at_ns,
            },
        )
        .await?;

        tracing::info!(
            %peer,
            account = %account_alias,
            client = %client_name,
            codec = %codec,
            "gateway session authenticated"
        );

        Ok(Self {
            stream,
            decoder,
            idle_timeout: config.idle_timeout,
            info: SessionInfo {
                peer,
                account_alias,
                client_name,
                client_version,
                codec,
                session_id,
                authenticated_at_ns,
            },
            messages_received: 0,
        })
    }

    pub fn info(&self) -> &SessionInfo {
        &self.info
    }

    pub fn messages_received(&self) -> u64 {
        self.messages_received
    }

    /// Next message from the gateway. `Ok(None)` means a clean close.
    pub async fn next_msg(&mut self) -> Result<Option<ClientMsg>, SessionError> {
        let mut buf = [0u8; 16 * 1024];
        loop {
            if let Some(msg) = self.decoder.next_message()? {
                self.messages_received += 1;
                return Ok(Some(msg));
            }
            let n = match tokio::time::timeout(self.idle_timeout, self.stream.read(&mut buf)).await
            {
                Ok(Ok(0)) => return Ok(None),
                Ok(Ok(n)) => n,
                Ok(Err(e)) => return Err(SessionError::Io(e)),
                Err(_) => {
                    return Err(SessionError::Protocol(format!(
                        "no data for {}s",
                        self.idle_timeout.as_secs()
                    )))
                }
            };
            self.decoder.push(&buf[..n])?;
        }
    }

    pub async fn send(&mut self, msg: &ServerMsg) -> Result<(), SessionError> {
        send(&mut self.stream, self.info.codec, msg).await
    }

    pub async fn shutdown(mut self, reason: &str) {
        let _ = self
            .send(&ServerMsg::Bye {
                reason: reason.to_string(),
            })
            .await;
        let _ = self.stream.shutdown().await;
    }
}

async fn next_with_timeout(
    stream: &mut TcpStream,
    decoder: &mut FrameDecoder,
    timeout: Duration,
) -> Result<ClientMsg, SessionError> {
    let mut buf = [0u8; 16 * 1024];
    loop {
        if let Some(msg) = decoder.next_message()? {
            return Ok(msg);
        }
        match tokio::time::timeout(timeout, stream.read(&mut buf)).await {
            Ok(Ok(0)) => return Err(SessionError::Closed),
            Ok(Ok(n)) => decoder.push(&buf[..n])?,
            Ok(Err(e)) => return Err(SessionError::Io(e)),
            Err(_) => return Err(SessionError::HandshakeTimeout),
        }
    }
}

async fn send(
    stream: &mut TcpStream,
    codec: WireCodec,
    msg: &ServerMsg,
) -> Result<(), SessionError> {
    let bytes = encode_server_msg(codec, msg)?;
    stream.write_all(&bytes).await?;
    stream.flush().await?;
    Ok(())
}

fn random_bytes_8() -> [u8; 8] {
    let mut b = [0u8; 8];
    let _ = getrandom::getrandom(&mut b);
    b
}
