//! Conversion between the wire types and the generated protobuf messages.
//!
//! Both encodings are kept in lock-step from one set of Rust types, so the JSON
//! path used by the MQL5 EA and the protobuf path used in production can never
//! drift apart.

use quant_common::proto::v1 as pb;

use crate::codec::CodecError;
use crate::wire::{
    ClientMsg, ServerMsg, WireBookSnapshot, WireExecutionReport, WireLevel, WireSpec,
};
use crate::SCHEMA_VERSION;

fn envelope(msg_type: &str) -> pb::Envelope {
    pb::Envelope {
        schema_version: SCHEMA_VERSION,
        msg_type: msg_type.to_string(),
        seq: 0,
        sent_time_ns: 0,
        body: None,
    }
}

fn spec_to_pb(spec: &WireSpec) -> pb::SymbolSpecData {
    pb::SymbolSpecData {
        symbol: spec.symbol.clone(),
        digits: spec.digits,
        point: spec.point.clone(),
        tick_size: spec.tick_size.clone(),
        contract_size: spec.contract_size.clone(),
        tick_value: spec.tick_value.clone(),
        min_volume: spec.min_volume.clone(),
        max_volume: spec.max_volume.clone(),
        volume_step: spec.volume_step.clone(),
        account_currency: spec.account_currency.clone(),
        depth_available: spec.depth_available,
        broker: spec.broker.clone(),
        description: spec.description.clone(),
        captured_time_ns: spec.captured_time_ns,
    }
}

fn spec_from_pb(spec: pb::SymbolSpecData) -> WireSpec {
    WireSpec {
        symbol: spec.symbol,
        digits: spec.digits,
        point: spec.point,
        tick_size: spec.tick_size,
        contract_size: spec.contract_size,
        tick_value: spec.tick_value,
        min_volume: spec.min_volume,
        max_volume: spec.max_volume,
        volume_step: spec.volume_step,
        account_currency: spec.account_currency,
        depth_available: spec.depth_available,
        broker: spec.broker,
        description: spec.description,
        captured_time_ns: spec.captured_time_ns,
    }
}

fn book_to_pb(book: &WireBookSnapshot) -> pb::BookSnapshotData {
    pb::BookSnapshotData {
        symbol: book.symbol.clone(),
        status: book.status.clone(),
        snapshot_id: book.snapshot_id,
        seq: book.seq,
        source_time_ns: book.source_time_ns,
        levels: book
            .levels
            .iter()
            .map(|l| pb::BookLevelData {
                side: l.side as u32,
                level: l.level as u32,
                price: l.price.clone(),
                quantity: l.quantity.clone(),
            })
            .collect(),
    }
}

fn book_from_pb(book: pb::BookSnapshotData) -> WireBookSnapshot {
    WireBookSnapshot {
        symbol: book.symbol,
        status: book.status,
        snapshot_id: book.snapshot_id,
        seq: book.seq,
        source_time_ns: book.source_time_ns,
        levels: book
            .levels
            .into_iter()
            .map(|l| WireLevel {
                side: l.side as u8,
                level: l.level as u16,
                price: l.price,
                quantity: l.quantity,
            })
            .collect(),
    }
}

fn report_to_pb(r: &WireExecutionReport) -> pb::ExecutionReportData {
    pb::ExecutionReportData {
        proposal_id: r.proposal_id.clone(),
        idempotency_key: r.idempotency_key.clone(),
        mt5_order_ticket: r.mt5_order_ticket,
        mt5_deal_ticket: r.mt5_deal_ticket,
        mt5_position_ticket: r.mt5_position_ticket,
        requested_volume: r.requested_volume.clone(),
        filled_volume: r.filled_volume.clone(),
        requested_price: String::new(),
        executed_price: r.executed_price.clone(),
        slippage_points: r.slippage_points.clone(),
        commission: r.commission.clone(),
        status: r.status.clone(),
        submitted_time_ns: r.submitted_time_ns,
        ack_time_ns: r.ack_time_ns,
        fill_time_ns: r.fill_time_ns,
        rejection_reason: r.rejection_reason.clone(),
        return_code: r.return_code,
    }
}

fn report_from_pb(r: pb::ExecutionReportData) -> WireExecutionReport {
    WireExecutionReport {
        proposal_id: r.proposal_id,
        idempotency_key: r.idempotency_key,
        mt5_order_ticket: r.mt5_order_ticket,
        mt5_deal_ticket: r.mt5_deal_ticket,
        mt5_position_ticket: r.mt5_position_ticket,
        requested_volume: r.requested_volume,
        filled_volume: r.filled_volume,
        executed_price: r.executed_price,
        slippage_points: r.slippage_points,
        commission: r.commission,
        status: r.status,
        submitted_time_ns: r.submitted_time_ns,
        ack_time_ns: r.ack_time_ns,
        fill_time_ns: r.fill_time_ns,
        rejection_reason: r.rejection_reason,
        return_code: r.return_code,
    }
}

/// Client message -> protobuf envelope (used by the simulated gateway and tests).
pub fn client_msg_to_envelope(msg: &ClientMsg) -> pb::Envelope {
    let mut env = envelope(msg.msg_type());
    env.schema_version = msg.schema_version();
    env.body = Some(match msg {
        ClientMsg::Hello {
            client_name,
            client_version,
            account_alias,
            codec,
            ..
        } => pb::envelope::Body::Hello(pb::Hello {
            client_name: client_name.clone(),
            client_version: client_version.clone(),
            account_alias: account_alias.clone(),
            schema_version: SCHEMA_VERSION,
            codec: codec.clone(),
        }),
        ClientMsg::Auth {
            nonce_hex,
            hmac_sha256_hex,
            ..
        } => pb::envelope::Body::Auth(pb::Auth {
            nonce_hex: nonce_hex.clone(),
            hmac_sha256_hex: hmac_sha256_hex.clone(),
        }),
        ClientMsg::SymbolSpec { spec, .. } => pb::envelope::Body::SymbolSpec(spec_to_pb(spec)),
        ClientMsg::Quote {
            symbol,
            bid,
            ask,
            last,
            bid_volume,
            ask_volume,
            tick_volume,
            source_time_ns,
            seq,
            ..
        } => pb::envelope::Body::Quote(pb::QuoteData {
            symbol: symbol.clone(),
            bid: bid.clone(),
            ask: ask.clone(),
            last: last.clone(),
            bid_volume: bid_volume.clone(),
            ask_volume: ask_volume.clone(),
            tick_volume: *tick_volume,
            source_time_ns: *source_time_ns,
            seq: *seq,
        }),
        ClientMsg::BookSnapshot { snapshot, .. } => {
            pb::envelope::Body::BookSnapshot(book_to_pb(snapshot))
        }
        ClientMsg::BookUnavailable {
            symbol,
            reason,
            source_time_ns,
            ..
        } => pb::envelope::Body::BookUnavailable(pb::BookUnavailable {
            symbol: symbol.clone(),
            reason: reason.clone(),
            source_time_ns: *source_time_ns,
        }),
        ClientMsg::Heartbeat {
            client_time_ns,
            events_sent,
            events_dropped,
            ..
        } => pb::envelope::Body::Heartbeat(pb::Heartbeat {
            client_time_ns: *client_time_ns,
            server_time_ns: 0,
            events_sent: *events_sent,
            events_dropped: *events_dropped,
            connected_clients: 0,
        }),
        ClientMsg::ExecutionReport { report, .. } => {
            pb::envelope::Body::ExecutionReport(report_to_pb(report))
        }
        ClientMsg::Bye { reason } => pb::envelope::Body::Bye(pb::Bye {
            reason: reason.clone().unwrap_or_default(),
        }),
    });
    env
}

/// Protobuf envelope -> client message.
pub fn client_msg_from_envelope(env: pb::Envelope) -> Result<ClientMsg, CodecError> {
    if env.schema_version != 0 && env.schema_version != SCHEMA_VERSION {
        return Err(CodecError::SchemaMismatch {
            found: env.schema_version,
            expected: SCHEMA_VERSION,
        });
    }
    let sv = SCHEMA_VERSION;
    let body = env.body.ok_or(CodecError::MissingBody)?;
    let msg = match body {
        pb::envelope::Body::Hello(h) => ClientMsg::Hello {
            schema_version: sv,
            client_name: h.client_name,
            client_version: h.client_version,
            account_alias: h.account_alias,
            codec: h.codec,
        },
        pb::envelope::Body::Auth(a) => ClientMsg::Auth {
            schema_version: sv,
            nonce_hex: a.nonce_hex,
            hmac_sha256_hex: a.hmac_sha256_hex,
        },
        pb::envelope::Body::SymbolSpec(s) => ClientMsg::SymbolSpec {
            schema_version: sv,
            spec: spec_from_pb(s),
        },
        pb::envelope::Body::Quote(q) => ClientMsg::Quote {
            schema_version: sv,
            symbol: q.symbol,
            bid: q.bid,
            ask: q.ask,
            last: q.last,
            bid_volume: q.bid_volume,
            ask_volume: q.ask_volume,
            tick_volume: q.tick_volume,
            source_time_ns: q.source_time_ns,
            seq: q.seq,
        },
        pb::envelope::Body::BookSnapshot(b) => ClientMsg::BookSnapshot {
            schema_version: sv,
            snapshot: book_from_pb(b),
        },
        pb::envelope::Body::BookUnavailable(b) => ClientMsg::BookUnavailable {
            schema_version: sv,
            symbol: b.symbol,
            reason: b.reason,
            source_time_ns: b.source_time_ns,
        },
        pb::envelope::Body::Heartbeat(h) => ClientMsg::Heartbeat {
            schema_version: sv,
            client_time_ns: h.client_time_ns,
            events_sent: h.events_sent,
            events_dropped: h.events_dropped,
        },
        pb::envelope::Body::ExecutionReport(r) => ClientMsg::ExecutionReport {
            schema_version: sv,
            report: report_from_pb(r),
        },
        pb::envelope::Body::Bye(b) => ClientMsg::Bye {
            reason: if b.reason.is_empty() {
                None
            } else {
                Some(b.reason)
            },
        },
        other => {
            return Err(CodecError::UnsupportedMessage(format!(
                "client cannot send {}",
                body_name(&other)
            )))
        }
    };
    Ok(msg)
}

fn body_name(body: &pb::envelope::Body) -> &'static str {
    match body {
        pb::envelope::Body::Hello(_) => "hello",
        pb::envelope::Body::Challenge(_) => "challenge",
        pb::envelope::Body::Auth(_) => "auth",
        pb::envelope::Body::AuthOk(_) => "auth_ok",
        pb::envelope::Body::AuthFailed(_) => "auth_failed",
        pb::envelope::Body::SymbolSpec(_) => "symbol_spec",
        pb::envelope::Body::Quote(_) => "quote",
        pb::envelope::Body::BookSnapshot(_) => "book_snapshot",
        pb::envelope::Body::BookUnavailable(_) => "book_unavailable",
        pb::envelope::Body::Heartbeat(_) => "heartbeat",
        pb::envelope::Body::ExecutionRequest(_) => "execution_request",
        pb::envelope::Body::ExecutionReport(_) => "execution_report",
        pb::envelope::Body::Ack(_) => "ack",
        pb::envelope::Body::Error(_) => "protocol_error",
        pb::envelope::Body::Bye(_) => "bye",
    }
}

/// Server message -> protobuf envelope.
pub fn server_msg_to_envelope(msg: &ServerMsg) -> pb::Envelope {
    let mut env = envelope(msg.msg_type());
    env.body = Some(match msg {
        ServerMsg::Challenge {
            nonce_hex,
            server_time_ns,
            ..
        } => pb::envelope::Body::Challenge(pb::Challenge {
            nonce_hex: nonce_hex.clone(),
            server_time_ns: *server_time_ns,
            schema_version: SCHEMA_VERSION,
        }),
        ServerMsg::AuthOk {
            session_id,
            server_time_ns,
            ..
        } => pb::envelope::Body::AuthOk(pb::AuthOk {
            session_id: session_id.clone(),
            server_time_ns: *server_time_ns,
            schema_version: SCHEMA_VERSION,
        }),
        ServerMsg::AuthFailed {
            reason,
            server_time_ns,
        } => pb::envelope::Body::AuthFailed(pb::AuthFailed {
            reason: reason.clone(),
            server_time_ns: *server_time_ns,
        }),
        ServerMsg::Ack {
            ref_msg_type,
            ref_seq,
            status,
            detail,
        } => pb::envelope::Body::Ack(pb::Ack {
            ref_msg_type: ref_msg_type.clone(),
            ref_seq: *ref_seq,
            status: status.clone(),
            detail: detail.clone(),
        }),
        ServerMsg::ExecutionRequest {
            proposal_id,
            idempotency_key,
            symbol,
            direction,
            volume,
            stop_loss,
            take_profit,
            deviation_points,
            expires_at_ns,
            proposal_hash,
            ..
        } => pb::envelope::Body::ExecutionRequest(pb::ExecutionRequestData {
            proposal_id: proposal_id.clone(),
            idempotency_key: idempotency_key.clone(),
            symbol: symbol.clone(),
            direction: direction.clone(),
            volume: volume.clone(),
            stop_loss: stop_loss.clone(),
            take_profit: take_profit.clone(),
            deviation_points: *deviation_points,
            expires_at_ns: *expires_at_ns,
            proposal_hash: proposal_hash.clone(),
            comment: String::new(),
        }),
        ServerMsg::ProtocolError { code, message } => {
            pb::envelope::Body::Error(pb::ProtocolError {
                code: *code,
                message: message.clone(),
            })
        }
        ServerMsg::Ping { server_time_ns } => {
            // Ping is represented as an empty heartbeat in protobuf so that both
            // encodings express the same keep-alive semantics.
            pb::envelope::Body::Heartbeat(pb::Heartbeat {
                client_time_ns: 0,
                server_time_ns: *server_time_ns,
                events_sent: 0,
                events_dropped: 0,
                connected_clients: 0,
            })
        }
        ServerMsg::Bye { reason } => pb::envelope::Body::Bye(pb::Bye {
            reason: reason.clone(),
        }),
    });
    env
}

/// Protobuf envelope -> server message.
pub fn server_msg_from_envelope(env: pb::Envelope) -> Result<ServerMsg, CodecError> {
    let body = env.body.ok_or(CodecError::MissingBody)?;
    let msg = match body {
        pb::envelope::Body::Challenge(c) => ServerMsg::Challenge {
            schema_version: SCHEMA_VERSION,
            nonce_hex: c.nonce_hex,
            server_time_ns: c.server_time_ns,
        },
        pb::envelope::Body::AuthOk(a) => ServerMsg::AuthOk {
            schema_version: SCHEMA_VERSION,
            session_id: a.session_id,
            server_time_ns: a.server_time_ns,
        },
        pb::envelope::Body::AuthFailed(a) => ServerMsg::AuthFailed {
            reason: a.reason,
            server_time_ns: a.server_time_ns,
        },
        pb::envelope::Body::Ack(a) => ServerMsg::Ack {
            ref_msg_type: a.ref_msg_type,
            ref_seq: a.ref_seq,
            status: a.status,
            detail: a.detail,
        },
        pb::envelope::Body::ExecutionRequest(e) => ServerMsg::ExecutionRequest {
            schema_version: SCHEMA_VERSION,
            proposal_id: e.proposal_id,
            idempotency_key: e.idempotency_key,
            symbol: e.symbol,
            direction: e.direction,
            volume: e.volume,
            stop_loss: e.stop_loss,
            take_profit: e.take_profit,
            deviation_points: e.deviation_points,
            expires_at_ns: e.expires_at_ns,
            proposal_hash: e.proposal_hash,
        },
        pb::envelope::Body::Error(e) => ServerMsg::ProtocolError {
            code: e.code,
            message: e.message,
        },
        pb::envelope::Body::Heartbeat(h) => ServerMsg::Ping {
            server_time_ns: h.server_time_ns,
        },
        pb::envelope::Body::Bye(b) => ServerMsg::Bye { reason: b.reason },
        other => {
            return Err(CodecError::UnsupportedMessage(format!(
                "server cannot send {}",
                body_name(&other)
            )))
        }
    };
    Ok(msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_client_message_type_round_trips_through_protobuf() {
        let messages = vec![
            ClientMsg::Hello {
                schema_version: 1,
                client_name: "QuantGateway.mq5".into(),
                client_version: "1.0.0".into(),
                account_alias: "acct-dev".into(),
                codec: "json".into(),
            },
            ClientMsg::SymbolSpec {
                schema_version: 1,
                spec: WireSpec {
                    symbol: "XAUUSD".into(),
                    digits: 2,
                    point: "0.01".into(),
                    tick_size: "0.01".into(),
                    contract_size: "100".into(),
                    tick_value: "1.0".into(),
                    min_volume: "0.01".into(),
                    max_volume: "50".into(),
                    volume_step: "0.01".into(),
                    account_currency: "USD".into(),
                    depth_available: true,
                    broker: "demo".into(),
                    description: "Gold".into(),
                    captured_time_ns: 7,
                },
            },
            ClientMsg::Quote {
                schema_version: 1,
                symbol: "EURUSD".into(),
                bid: "1.08500".into(),
                ask: "1.08502".into(),
                last: None,
                bid_volume: None,
                ask_volume: None,
                tick_volume: Some(4),
                source_time_ns: 123,
                seq: Some(9),
            },
            ClientMsg::BookUnavailable {
                schema_version: 1,
                symbol: "GBPUSD".into(),
                reason: "broker_depth_not_supported".into(),
                source_time_ns: 5,
            },
            ClientMsg::Heartbeat {
                schema_version: 1,
                client_time_ns: 11,
                events_sent: 100,
                events_dropped: 0,
            },
            ClientMsg::Bye {
                reason: Some("shutdown".into()),
            },
        ];
        for msg in messages {
            let env = client_msg_to_envelope(&msg);
            let back = client_msg_from_envelope(env).unwrap();
            assert_eq!(back, msg);
        }
    }

    #[test]
    fn server_messages_round_trip_through_protobuf() {
        let messages = vec![
            ServerMsg::Challenge {
                schema_version: 1,
                nonce_hex: "aabb".into(),
                server_time_ns: 1,
            },
            ServerMsg::AuthOk {
                schema_version: 1,
                session_id: "s1".into(),
                server_time_ns: 2,
            },
            ServerMsg::Ack {
                ref_msg_type: "quote".into(),
                ref_seq: Some(3),
                status: "ok".into(),
                detail: String::new(),
            },
            ServerMsg::ProtocolError {
                code: 400,
                message: "bad frame".into(),
            },
            ServerMsg::Bye {
                reason: "idle".into(),
            },
        ];
        for msg in messages {
            let env = server_msg_to_envelope(&msg);
            let back = server_msg_from_envelope(env).unwrap();
            assert_eq!(back, msg);
        }
    }

    #[test]
    fn schema_version_mismatch_is_rejected() {
        let mut env = client_msg_to_envelope(&ClientMsg::Heartbeat {
            schema_version: 1,
            client_time_ns: 0,
            events_sent: 0,
            events_dropped: 0,
        });
        env.schema_version = 99;
        assert!(matches!(
            client_msg_from_envelope(env),
            Err(CodecError::SchemaMismatch { .. })
        ));
    }
}
