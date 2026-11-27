//! Framing and encoding.
//!
//! Two encodings, one logical protocol:
//!  * JSON       - newline delimited, used by the MQL5 EA (`SocketSend`).
//!  * Protobuf   - 4-byte big-endian length prefix, used in production and for
//!                 archival, generated from `proto/quant/v1`.
//!
//! Framing is length-delimited in both cases so that a partially received
//! message can never be parsed as a complete one.

use quant_common::config::WireCodec;

use crate::proto_convert::client_msg_from_envelope;
use crate::wire::{ClientMsg, ServerMsg};

/// Largest frame accepted, counted *before* decoding.
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("frame exceeds the {0} byte limit")]
    FrameTooLarge(usize),
    #[error("malformed JSON frame: {0}")]
    Json(String),
    #[error("malformed protobuf frame: {0}")]
    Protobuf(String),
    #[error("protobuf envelope has no body")]
    MissingBody,
    #[error("unsupported message type: {0}")]
    UnsupportedMessage(String),
    #[error("schema version {found} is not supported (expected {expected})")]
    SchemaMismatch { found: u32, expected: u32 },
    #[error("connection closed mid-frame")]
    Truncated,
}

/// Encode a server message for transmission.
pub fn encode_server_msg(codec: WireCodec, msg: &ServerMsg) -> Result<Vec<u8>, CodecError> {
    match codec {
        WireCodec::Json => {
            let mut bytes = serde_json::to_vec(msg).map_err(|e| CodecError::Json(e.to_string()))?;
            bytes.push(b'\n');
            Ok(bytes)
        }
        WireCodec::Protobuf => {
            let envelope = crate::proto_convert::server_msg_to_envelope(msg);
            let mut buf = Vec::with_capacity(256);
            let len = prost::Message::encoded_len(&envelope);
            buf.extend_from_slice(&(len as u32).to_be_bytes());
            prost::Message::encode(&envelope, &mut buf)
                .map_err(|e| CodecError::Protobuf(e.to_string()))?;
            Ok(buf)
        }
    }
}

/// Decode a single payload (without framing) for tests and offline tooling.
pub fn decode_client_payload(codec: WireCodec, payload: &[u8]) -> Result<ClientMsg, CodecError> {
    match codec {
        WireCodec::Json => {
            serde_json::from_slice(payload).map_err(|e| CodecError::Json(e.to_string()))
        }
        WireCodec::Protobuf => {
            let env = <quant_common::proto::v1::Envelope as prost::Message>::decode(payload)
                .map_err(|e| CodecError::Protobuf(e.to_string()))?;
            client_msg_from_envelope(env)
        }
    }
}

/// Decode a single payload as a server message (used by clients and tests).
pub fn decode_server_payload(codec: WireCodec, payload: &[u8]) -> Result<ServerMsg, CodecError> {
    match codec {
        WireCodec::Json => {
            serde_json::from_slice(payload).map_err(|e| CodecError::Json(e.to_string()))
        }
        WireCodec::Protobuf => {
            let env = <quant_common::proto::v1::Envelope as prost::Message>::decode(payload)
                .map_err(|e| CodecError::Protobuf(e.to_string()))?;
            crate::proto_convert::server_msg_from_envelope(env)
        }
    }
}

/// Incremental frame reader.
///
/// Bytes are accumulated until a complete frame is present. The decoder never
/// blocks, never allocates beyond `max_frame` and never returns a partial
/// message.
#[derive(Debug)]
pub struct FrameDecoder {
    codec: WireCodec,
    buf: Vec<u8>,
    max_frame: usize,
}

impl FrameDecoder {
    pub fn new(codec: WireCodec, max_frame: usize) -> Self {
        Self {
            codec,
            buf: Vec::with_capacity(8 * 1024),
            max_frame: max_frame.clamp(64, MAX_FRAME_BYTES),
        }
    }

    pub fn codec(&self) -> WireCodec {
        self.codec
    }

    /// Switch codec (only used right after codec detection).
    pub fn set_codec(&mut self, codec: WireCodec) {
        self.codec = codec;
    }

    pub fn buffered_len(&self) -> usize {
        self.buf.len()
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<(), CodecError> {
        if self.buf.len() + bytes.len() > self.max_frame + 4 {
            return Err(CodecError::FrameTooLarge(self.buf.len() + bytes.len()));
        }
        self.buf.extend_from_slice(bytes);
        Ok(())
    }

    /// Extract the next complete frame, if one is buffered.
    pub fn next_payload(&mut self) -> Result<Option<Vec<u8>>, CodecError> {
        match self.codec {
            WireCodec::Json => {
                if let Some(idx) = self.buf.iter().position(|b| *b == b'\n') {
                    let line: Vec<u8> = self.buf.drain(..=idx).collect();
                    let trimmed = &line[..line.len() - 1];
                    if trimmed.iter().all(|b| b.is_ascii_whitespace()) {
                        return Ok(Some(Vec::new())); // blank keep-alive line
                    }
                    Ok(Some(trimmed.to_vec()))
                } else {
                    if self.buf.len() > self.max_frame {
                        return Err(CodecError::FrameTooLarge(self.buf.len()));
                    }
                    Ok(None)
                }
            }
            WireCodec::Protobuf => {
                if self.buf.len() < 4 {
                    return Ok(None);
                }
                let len = u32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]) as usize;
                if len > self.max_frame {
                    return Err(CodecError::FrameTooLarge(len));
                }
                if self.buf.len() < 4 + len {
                    return Ok(None);
                }
                let payload = self.buf[4..4 + len].to_vec();
                self.buf.drain(..4 + len);
                Ok(Some(payload))
            }
        }
    }

    /// Next decoded client message, if a complete one is buffered.
    pub fn next_message(&mut self) -> Result<Option<ClientMsg>, CodecError> {
        match self.next_payload()? {
            None => Ok(None),
            Some(p) if p.is_empty() => Ok(Some(ClientMsg::Heartbeat {
                schema_version: super::SCHEMA_VERSION,
                client_time_ns: 0,
                events_sent: 0,
                events_dropped: 0,
            })),
            Some(p) => decode_client_payload(self.codec, &p).map(Some),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hello() -> ClientMsg {
        ClientMsg::Hello {
            schema_version: 1,
            client_name: "QuantGateway.mq5".to_string(),
            client_version: "1.0.0".to_string(),
            account_alias: "acct-dev".to_string(),
            codec: "json".to_string(),
        }
    }

    fn quote() -> ClientMsg {
        ClientMsg::Quote {
            schema_version: 1,
            symbol: "XAUUSD".to_string(),
            bid: "2043.17".to_string(),
            ask: "2043.31".to_string(),
            last: None,
            bid_volume: None,
            ask_volume: None,
            tick_volume: Some(11),
            source_time_ns: 1_795_780_000_123_456_789,
            seq: Some(77),
        }
    }

    #[test]
    fn json_frames_are_newline_delimited() {
        let bytes = encode_server_msg(
            WireCodec::Json,
            &ServerMsg::Ping { server_time_ns: 1 },
        )
        .unwrap();
        assert!(bytes.ends_with(b"\n"));
    }

    #[test]
    fn json_decoder_handles_split_reads() {
        let msg = quote();
        let mut payload = serde_json::to_vec(&msg).unwrap();
        payload.push(b'\n');
        let (a, b) = payload.split_at(10);

        let mut dec = FrameDecoder::new(WireCodec::Json, 4096);
        dec.push(a).unwrap();
        assert!(dec.next_message().unwrap().is_none(), "no partial message");
        dec.push(b).unwrap();
        assert_eq!(dec.next_message().unwrap(), Some(msg));
        assert!(dec.next_message().unwrap().is_none());
    }

    #[test]
    fn json_decoder_rejects_oversized_frames() {
        let mut dec = FrameDecoder::new(WireCodec::Json, 64);
        let err = dec.push(&vec![b'x'; 1024]).unwrap_err();
        assert!(matches!(err, CodecError::FrameTooLarge(_)));
    }

    #[test]
    fn protobuf_round_trips_through_the_envelope() {
        let msg = quote();
        // client -> server direction: build an envelope the same way the EA
        // would, then decode it.
        let env = crate::proto_convert::client_msg_to_envelope(&msg);
        let mut buf = Vec::new();
        let len = prost::Message::encoded_len(&env);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
        prost::Message::encode(&env, &mut buf).unwrap();

        let mut dec = FrameDecoder::new(WireCodec::Protobuf, 4096);
        dec.push(&buf[..3]).unwrap();
        assert!(dec.next_message().unwrap().is_none());
        dec.push(&buf[3..]).unwrap();
        assert_eq!(dec.next_message().unwrap(), Some(msg));
    }

    #[test]
    fn protobuf_decoder_rejects_bad_length_prefix() {
        let mut dec = FrameDecoder::new(WireCodec::Protobuf, 128);
        dec.push(&u32::MAX.to_be_bytes()).unwrap();
        assert!(matches!(
            dec.next_message(),
            Err(CodecError::FrameTooLarge(_))
        ));
    }

    #[test]
    fn schema_mismatch_is_reported_not_ignored() {
        let mut msg = hello();
        if let ClientMsg::Hello { schema_version, .. } = &mut msg {
            *schema_version = 99;
        }
        let mut bytes = serde_json::to_vec(&msg).unwrap();
        bytes.push(b'\n');
        let mut dec = FrameDecoder::new(WireCodec::Json, 4096);
        dec.push(&bytes).unwrap();
        // decoding succeeds structurally; version enforcement is done by the
        // session so that the error can be reported to the client.
        let decoded = dec.next_message().unwrap().unwrap();
        assert_eq!(decoded.schema_version(), 99);
    }
}
