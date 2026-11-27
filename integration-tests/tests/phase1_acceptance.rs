//! Phase 1 acceptance test (PRD §"First milestone acceptance test"):
//!
//! > Record a continuous session, disconnect MT5, reconnect, recover the feed,
//! > verify timestamp ordering and replay the recorded events deterministically.
//!
//! The simulated gateway stands in for the MT5 terminal; everything from the TCP
//! handshake onwards is the real production path.

use std::path::Path;
use std::time::{Duration, Instant};

use quant_common::config::{dev_config, Config};
use quant_common::time::now_wall_ns;
use quant_ingestion::RecordedPayload;
use quant_mt5_bridge::Bridge;
use quant_mt5_gateway::client::{GatewayClient, GatewayClientConfig};
use quant_mt5_gateway::sim::{wire_spec_for, PriceWalk};
use quant_mt5_gateway::wire::WireBookSnapshot;
use quant_persistence::replay::IntoMarketEvent;
use quant_persistence::Recording;

fn test_config(dir: &Path) -> Config {
    let mut cfg = dev_config();
    cfg.recording.directory = dir.join("recordings");
    cfg.wire.listen = "127.0.0.1:0".to_string();
    cfg.health.listen = "127.0.0.1:0".to_string();
    cfg
}

fn client_config(addr: std::net::SocketAddr, secret: Vec<u8>) -> GatewayClientConfig {
    GatewayClientConfig {
        peer: addr,
        secret,
        codec: quant_common::config::WireCodec::Json,
        account_alias: "acct-test".to_string(),
        client_name: "QuantGateway.mq5 (test)".to_string(),
        client_version: "1.0.0".to_string(),
        timeout: Duration::from_secs(5),
    }
}

async fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test]
async fn records_a_session_recovers_from_disconnect_and_replays_deterministically() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = test_config(tmp.path());
    let secret = cfg.auth.resolve_secret().expect("dev secret");
    let bridge = Bridge::start(&cfg).await.expect("bridge starts");
    let addr = bridge.listen_addr;
    let recording_dir = bridge.recording_dir.clone();

    // ---- session 1: 20 quotes -------------------------------------------
    let mut client = GatewayClient::connect(&client_config(addr, secret.clone()))
        .await
        .expect("first session authenticates");
    client
        .send_spec(&wire_spec_for("EURUSD", false).expect("sim spec"))
        .await
        .expect("spec sent");

    let mut walk = PriceWalk::new("EURUSD", 7).expect("walk");
    let base = now_wall_ns();
    for seq in 1..=20u64 {
        let (bid, ask) = walk.next_quote();
        client
            .send_quote(
                "EURUSD",
                &bid,
                &ask,
                base + (seq as i64) * 1_000_000,
                seq,
                None,
            )
            .await
            .expect("quote sent");
    }
    wait_until("the first 20 quotes to be recorded", || {
        bridge.pipeline.stats().recorded >= 20
    })
    .await;

    // ---- simulated MT5 disconnect ---------------------------------------
    drop(client);
    tokio::time::sleep(Duration::from_millis(200)).await;

    // ---- session 2: reconnect and continue the stream --------------------
    let mut client = GatewayClient::connect(&client_config(addr, secret))
        .await
        .expect("reconnect authenticates");
    client
        .send_spec(&wire_spec_for("EURUSD", false).expect("sim spec"))
        .await
        .expect("spec resent");
    for seq in 21..=30u64 {
        let (bid, ask) = walk.next_quote();
        client
            .send_quote(
                "EURUSD",
                &bid,
                &ask,
                base + (seq as i64) * 1_000_000,
                seq,
                None,
            )
            .await
            .expect("quote sent after reconnect");
    }
    wait_until("the reconnected stream to be recorded", || {
        bridge.pipeline.stats().recorded >= 30
    })
    .await;

    let stats = bridge.pipeline.stats();
    assert_eq!(stats.received, 30);
    assert_eq!(
        stats.accepted, 30,
        "all quotes were fresh and inside limits"
    );
    assert_eq!(
        stats.sequence_gaps, 0,
        "the reconnect must not create a gap"
    );
    assert_eq!(stats.sink_errors, 0);

    bridge.stop().await;

    // ---- verification ---------------------------------------------------
    let recording = Recording::load(&recording_dir).expect("recording loads");
    assert_eq!(recording.records.len(), 30, "every event is archived");
    assert!(recording
        .manifest
        .instruments
        .iter()
        .any(|i| i.symbol == "EURUSD"));

    let ordering = recording.ordering();
    assert_eq!(ordering.out_of_order, 0, "timestamps must be ordered");
    assert_eq!(ordering.duplicate_event_ids, 0);

    for record in &recording.records {
        assert_eq!(record.event_type, "quote");
        assert!(record.accepted, "fresh quotes are accepted: {record:?}");
        match &record.payload {
            RecordedPayload::Quote {
                bid_ticks,
                ask_ticks,
                ..
            } => {
                assert_eq!(ask_ticks - bid_ticks, 2, "two-tick spread is preserved");
                assert!(*bid_ticks > 0);
            }
            other => panic!("unexpected payload {other:?}"),
        }
    }

    // ---- deterministic replay -------------------------------------------
    let digest_a = recording.digest();
    let digest_b = Recording::load(&recording_dir).expect("reload").digest();
    assert_eq!(
        digest_a, digest_b,
        "the same bytes must yield the same digest"
    );

    let mut replayed = 0usize;
    for record in &recording.records {
        let event = record.to_market_event().expect("record converts back");
        assert_eq!(event.symbol.as_str(), "EURUSD");
        replayed += 1;
    }
    assert_eq!(replayed, 30, "every archived event replays");

    // The recording is the source of truth: it keeps the raw event shape.
    let first = &recording.records[0];
    assert!(
        recording
            .records
            .windows(2)
            .all(|w| w[1].source_time_ns >= w[0].source_time_ns),
        "source timestamps are non-decreasing"
    );
    assert_eq!(first.symbol, "EURUSD");
}

#[tokio::test]
async fn a_wrong_shared_secret_is_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = test_config(tmp.path());
    let bridge = Bridge::start(&cfg).await.expect("bridge starts");

    let result = GatewayClient::connect(&client_config(
        bridge.listen_addr,
        b"not-the-shared-secret-of-this-bridge".to_vec(),
    ))
    .await;
    assert!(result.is_err(), "authentication must fail");

    wait_until("the auth failure to be counted", || {
        bridge.health.snapshot().sessions.auth_failures >= 1
    })
    .await;
    assert_eq!(bridge.pipeline.stats().recorded, 0);
    bridge.stop().await;
}

#[tokio::test]
async fn protobuf_sessions_record_the_same_events_as_json() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = test_config(tmp.path());
    let secret = cfg.auth.resolve_secret().expect("dev secret");
    let bridge = Bridge::start(&cfg).await.expect("bridge starts");
    let dir = bridge.recording_dir.clone();

    let mut config = client_config(bridge.listen_addr, secret);
    config.codec = quant_common::config::WireCodec::Protobuf;
    let mut client = GatewayClient::connect(&config).await.expect("connect");

    client
        .send_spec(&wire_spec_for("XAUUSD", true).expect("spec"))
        .await
        .expect("spec");
    client
        .send_book(&WireBookSnapshot {
            symbol: "XAUUSD".to_string(),
            status: "AVAILABLE".to_string(),
            snapshot_id: 1,
            seq: Some(1),
            source_time_ns: now_wall_ns(),
            levels: vec![
                quant_mt5_gateway::wire::WireLevel {
                    side: 0,
                    level: 0,
                    price: "2043.17".to_string(),
                    quantity: "4.0".to_string(),
                },
                quant_mt5_gateway::wire::WireLevel {
                    side: 1,
                    level: 0,
                    price: "2043.31".to_string(),
                    quantity: "3.0".to_string(),
                },
            ],
        })
        .await
        .expect("book");
    let mut gold = PriceWalk::new("XAUUSD", 3).expect("walk");
    let base = now_wall_ns();
    for seq in 1..=5u64 {
        let (bid, ask) = gold.next_quote();
        client
            .send_quote(
                "XAUUSD",
                &bid,
                &ask,
                base + (seq as i64) * 1_000_000,
                seq,
                None,
            )
            .await
            .expect("quote");
    }

    wait_until("protobuf events to be recorded", || {
        bridge.pipeline.stats().recorded >= 6
    })
    .await;
    bridge.stop().await;

    let recording = Recording::load(&dir).expect("recording loads");
    assert_eq!(recording.len(), 6, "5 quotes + 1 depth snapshot");
    let books: Vec<_> = recording
        .records
        .iter()
        .filter_map(|r| match &r.payload {
            RecordedPayload::BookSnapshot { status, levels, .. } => Some((status, levels.len())),
            _ => None,
        })
        .collect();
    assert_eq!(books, vec![(&"AVAILABLE".to_string(), 2)]);
}

#[tokio::test]
async fn stale_quotes_are_archived_but_rejected() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = test_config(tmp.path());
    let secret = cfg.auth.resolve_secret().expect("dev secret");
    let bridge = Bridge::start(&cfg).await.expect("bridge starts");
    let dir = bridge.recording_dir.clone();

    let mut client = GatewayClient::connect(&client_config(bridge.listen_addr, secret))
        .await
        .expect("connect");
    client
        .send_spec(&wire_spec_for("GBPUSD", false).expect("spec"))
        .await
        .expect("spec");

    let mut walk = PriceWalk::new("GBPUSD", 11).expect("walk");
    let stale_base = now_wall_ns() - 5_000_000_000; // five seconds old
    for seq in 1..=3u64 {
        let (bid, ask) = walk.next_quote();
        client
            .send_quote(
                "GBPUSD",
                &bid,
                &ask,
                stale_base + (seq as i64) * 1_000_000,
                seq,
                None,
            )
            .await
            .expect("quote");
    }

    wait_until("stale quotes to be recorded", || {
        bridge.pipeline.stats().recorded >= 3
    })
    .await;
    let stats = bridge.pipeline.stats();
    assert_eq!(stats.recorded, 3, "rejected events are still archived");
    assert_eq!(stats.rejected, 3);
    assert_eq!(stats.accepted, 0);
    bridge.stop().await;

    let recording = Recording::load(&dir).expect("recording loads");
    assert!(recording.records.iter().all(|r| !r.accepted));
    assert!(recording
        .records
        .iter()
        .all(|r| r.quality_flags.iter().any(|f| f == "STALE_SOURCE")));
}
