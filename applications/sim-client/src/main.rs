//! `sim-client` - a deterministic stand-in for the MT5 Expert Advisor.
//!
//! It performs the real handshake, reports real contract specifications and
//! streams a reproducible price walk, so the whole Phase 1 pipeline can be
//! exercised (and the acceptance test automated) without a live terminal.
//!
//! It is not a market simulator: no matching engine, no order book evolution,
//! no execution. Quotations only.

use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use quant_common::config::WireCodec;
use quant_common::time::now_wall_ns;
use quant_mt5_gateway::client::{GatewayClient, GatewayClientConfig};
use quant_mt5_gateway::sim::{wire_spec_for, PriceWalk};
use quant_mt5_gateway::wire::{WireBookSnapshot, WireLevel};

const DEV_SECRET: &str = "dev-insecure-secret-change-me";

struct Args {
    addr: String,
    secret: String,
    codec: WireCodec,
    symbols: Vec<String>,
    rate_ms: u64,
    duration_secs: u64,
    seed: u64,
    disconnect_after_secs: Option<u64>,
    depth: bool,
    account: String,
}

fn parse_args() -> anyhow::Result<Args> {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut args = Args {
        addr: "127.0.0.1:5555".to_string(),
        secret: std::env::var("QUANT_GATEWAY_SECRET").unwrap_or_else(|_| DEV_SECRET.to_string()),
        codec: WireCodec::Json,
        symbols: vec![
            "EURUSD".to_string(),
            "GBPUSD".to_string(),
            "USDJPY".to_string(),
            "XAUUSD".to_string(),
        ],
        rate_ms: 200,
        duration_secs: 10,
        seed: 42,
        disconnect_after_secs: None,
        depth: false,
        account: "acct-sim".to_string(),
    };

    let mut i = 0;
    while i < argv.len() {
        let value = |i: usize, flag: &str| -> anyhow::Result<String> {
            argv.get(i + 1)
                .cloned()
                .with_context(|| format!("{flag} requires a value"))
        };
        match argv[i].as_str() {
            "--addr" => {
                args.addr = value(i, "--addr")?;
                i += 2;
            }
            "--secret" => {
                args.secret = value(i, "--secret")?;
                i += 2;
            }
            "--codec" => {
                let raw = value(i, "--codec")?;
                args.codec =
                    WireCodec::parse(&raw).with_context(|| format!("unknown codec `{raw}`"))?;
                i += 2;
            }
            "--symbols" => {
                let raw = value(i, "--symbols")?;
                args.symbols = raw
                    .split(',')
                    .map(|s| s.trim().to_ascii_uppercase())
                    .filter(|s| !s.is_empty())
                    .collect();
                i += 2;
            }
            "--rate-ms" => {
                args.rate_ms = value(i, "--rate-ms")?.parse()?;
                i += 2;
            }
            "--duration-secs" => {
                args.duration_secs = value(i, "--duration-secs")?.parse()?;
                i += 2;
            }
            "--seed" => {
                args.seed = value(i, "--seed")?.parse()?;
                i += 2;
            }
            "--disconnect-after-secs" => {
                args.disconnect_after_secs = Some(value(i, "--disconnect-after-secs")?.parse()?);
                i += 2;
            }
            "--depth" => {
                args.depth = true;
                i += 1;
            }
            "--account" => {
                args.account = value(i, "--account")?;
                i += 2;
            }
            "--help" | "-h" => {
                print_usage();
                std::process::exit(0);
            }
            other => bail!("unknown argument `{other}`"),
        }
    }

    if args.symbols.is_empty() {
        bail!("at least one symbol is required");
    }
    if args.rate_ms == 0 {
        bail!("--rate-ms must be positive");
    }
    Ok(args)
}

fn print_usage() {
    println!(
        "usage: sim-client [options]\n  \
         --addr HOST:PORT          bridge address (default 127.0.0.1:5555)\n  \
         --secret SECRET           shared secret (default: $QUANT_GATEWAY_SECRET or the dev secret)\n  \
         --codec json|protobuf     wire codec (default json)\n  \
         --symbols A,B,C           instruments to stream\n  \
         --rate-ms N               milliseconds between quote bursts (default 200)\n  \
         --duration-secs N         how long to stream (default 10)\n  \
         --seed N                  deterministic price-walk seed\n  \
         --disconnect-after-secs N drop the connection once, then reconnect\n  \
         --depth                   publish a synthetic depth snapshot instead of reporting depth unavailable\n  \
         --account ALIAS           account alias sent in the handshake"
    );
}

struct SymbolWalk {
    symbol: String,
    walk: PriceWalk,
    seq: u64,
}

fn book_snapshot(walk: &SymbolWalk, snapshot_id: u64) -> WireBookSnapshot {
    let (bid, ask) = walk.walk.current();
    WireBookSnapshot {
        symbol: walk.symbol.clone(),
        status: "AVAILABLE".to_string(),
        snapshot_id,
        // The quote stream owns the sequence counter. Depth carries a snapshot
        // id instead, exactly like the MQL5 gateway does: reusing one counter
        // across two streams would (correctly) be reported as a sequence gap.
        seq: None,
        source_time_ns: now_wall_ns(),
        levels: vec![
            WireLevel {
                side: 0,
                level: 0,
                price: bid,
                quantity: "3.0".to_string(),
            },
            WireLevel {
                side: 1,
                level: 0,
                price: ask,
                quantity: "2.5".to_string(),
            },
        ],
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    quant_common::telemetry::init("info");
    let args = parse_args()?;

    let peer: std::net::SocketAddr = args.addr.parse().context("--addr must be host:port")?;
    let mut walks: Vec<SymbolWalk> = args
        .symbols
        .iter()
        .map(|s| {
            let walk = PriceWalk::new(s, args.seed)
                .with_context(|| format!("`{s}` is not a supported simulation symbol"))?;
            Ok(SymbolWalk {
                symbol: s.clone(),
                walk,
                seq: 0,
            })
        })
        .collect::<anyhow::Result<_>>()?;

    let client_config = GatewayClientConfig {
        peer,
        secret: args.secret.clone().into_bytes(),
        codec: args.codec,
        account_alias: args.account.clone(),
        client_name: "QuantGateway.mq5 (simulated)".to_string(),
        client_version: "1.0.0".to_string(),
        timeout: Duration::from_secs(5),
    };

    println!(
        "sim-client: {} -> {} symbols, codec {}, {} ms, {} s",
        args.addr,
        walks.len(),
        args.codec,
        args.rate_ms,
        args.duration_secs
    );

    let mut client = connect(&client_config).await?;
    register(&mut client, &walks, args.depth).await?;

    let deadline = Instant::now() + Duration::from_secs(args.duration_secs);
    let disconnect_at = args
        .disconnect_after_secs
        .map(|s| Instant::now() + Duration::from_secs(s));
    let mut disconnected = false;
    let mut sent: u64 = 0;
    let mut book_snapshots: u64 = 0;
    let mut last_heartbeat = Instant::now();

    while Instant::now() < deadline {
        if let Some(at) = disconnect_at {
            if !disconnected && Instant::now() >= at {
                println!("sim-client: simulating an MT5 disconnect");
                drop(client);
                disconnected = true;
                tokio::time::sleep(Duration::from_millis(300)).await;
                client = connect(&client_config).await?;
                register(&mut client, &walks, args.depth).await?;
            }
        }

        for symbol in walks.iter_mut() {
            symbol.seq += 1;
            let (bid, ask) = symbol.walk.next_quote();
            client
                .send_quote(&symbol.symbol, &bid, &ask, now_wall_ns(), symbol.seq, None)
                .await
                .with_context(|| format!("sending {} quote", symbol.symbol))?;
            sent += 1;
            if args.depth && symbol.seq % 5 == 0 {
                book_snapshots += 1;
                let snapshot = book_snapshot(symbol, book_snapshots);
                client
                    .send_book(&snapshot)
                    .await
                    .with_context(|| format!("sending {} depth", symbol.symbol))?;
            }
        }

        if last_heartbeat.elapsed() >= Duration::from_secs(2) {
            client.send_heartbeat(sent).await?;
            last_heartbeat = Instant::now();
            // Drain any server messages (ping/ack) so the socket never backs up.
            while let Ok(Ok(Some(_))) =
                tokio::time::timeout(Duration::from_millis(1), client.recv()).await
            {}
        }

        tokio::time::sleep(Duration::from_millis(args.rate_ms)).await;
    }

    if !args.depth {
        for symbol in &walks {
            client
                .send_book_unavailable(&symbol.symbol, "broker_depth_not_supported", now_wall_ns())
                .await
                .ok();
        }
    }

    println!(
        "sim-client: sent {sent} quotes across {} symbols",
        walks.len()
    );
    Ok(())
}

async fn connect(config: &GatewayClientConfig) -> anyhow::Result<GatewayClient> {
    GatewayClient::connect(config)
        .await
        .map_err(|e| anyhow::anyhow!("handshake with {} failed: {e}", config.peer))
}

async fn register(
    client: &mut GatewayClient,
    walks: &[SymbolWalk],
    depth: bool,
) -> anyhow::Result<()> {
    for symbol in walks {
        let spec = wire_spec_for(&symbol.symbol, depth)
            .with_context(|| format!("no simulated spec for {}", symbol.symbol))?;
        client.send_spec(&spec).await?;
        if !depth {
            client
                .send_book_unavailable(&symbol.symbol, "broker_depth_not_supported", now_wall_ns())
                .await?;
        }
    }
    Ok(())
}
