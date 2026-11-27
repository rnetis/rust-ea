//! `mt5-bridge` - Phase 1 market-data service.
//!
//! Usage:
//!   mt5-bridge [--config PATH] [--dev] [--run-for SECONDS] [--version]
//!
//! Shutdown: SIGINT and SIGTERM both stop the bridge gracefully - listeners are
//! released and the recording is flushed before the process exits, so a service
//! manager or container runtime can restart it without losing archivable data.

use std::time::Duration;

use anyhow::Context;
use quant_common::config::{self, Config};
use quant_common::telemetry;
use quant_mt5_bridge::{Bridge, PROTOCOL_VERSION};

fn usage() -> &'static str {
    "usage: mt5-bridge [--config PATH] [--dev] [--run-for SECONDS] [--version]\n  \
     --config PATH   TOML configuration (default: configs/default.toml)\n  \
     --dev           use the insecure development configuration\n  \
     --run-for SECS  stop automatically after SECS seconds\n  \
     --version       print the version and exit"
}

/// Resolve when the process is asked to stop, by Ctrl-C or by SIGTERM.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(err) => {
                tracing::warn!(error = %err, "cannot install a SIGTERM handler; falling back to Ctrl-C");
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => tracing::info!("SIGINT received, shutting down"),
            _ = sigterm.recv() => tracing::info!("SIGTERM received, shutting down"),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!("interrupt received, shutting down");
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut config_path: Option<String> = None;
    let mut force_dev = false;
    let mut run_for: Option<u64> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--config" | "-c" => {
                config_path = args.get(i + 1).cloned();
                i += 2;
            }
            "--dev" => {
                force_dev = true;
                i += 1;
            }
            "--run-for" => {
                run_for = args.get(i + 1).and_then(|s| s.parse().ok());
                i += 2;
            }
            "--help" | "-h" => {
                println!("{}", usage());
                return Ok(());
            }
            "--version" | "-V" => {
                println!(
                    "mt5-bridge {} (protocol v{PROTOCOL_VERSION})",
                    env!("CARGO_PKG_VERSION")
                );
                return Ok(());
            }
            other => {
                eprintln!("unknown argument: {other}\n{}", usage());
                std::process::exit(2);
            }
        }
    }

    telemetry::init("info,quant_ingestion=debug");

    let default_path = "configs/default.toml";
    let config =
        if force_dev || (config_path.is_none() && !std::path::Path::new(default_path).exists()) {
            tracing::warn!(
                "running with the insecure development configuration; \
             set QUANT_GATEWAY_SECRET and use --config for real data"
            );
            config::dev_config()
        } else {
            let path = config_path.unwrap_or_else(|| default_path.to_string());
            Config::load(&path).with_context(|| format!("cannot load configuration `{path}`"))?
        };

    let bridge = Bridge::start(&config)
        .await
        .context("bridge failed to start")?;

    println!("──────────────────────────────────────────────────────────────");
    println!(" forex-quant · mt5-bridge · protocol v{PROTOCOL_VERSION}");
    println!("──────────────────────────────────────────────────────────────");
    println!(" gateway listener : tcp://{}", bridge.listen_addr);
    match bridge.api_addr {
        Some(addr) => println!(" health dashboard : http://{addr}/  (metrics at /metrics)"),
        None => println!(" health dashboard : disabled (health.listen port 0)"),
    }
    println!(" recording        : {}", bridge.recording_dir.display());
    println!(" account alias    : {}", bridge.account_alias);
    println!(" codec            : {}", config.wire.codec);
    println!(" instruments      : {}", config.symbols().join(", "));
    println!("──────────────────────────────────────────────────────────────");
    println!(" waiting for the MT5 gateway to connect… (Ctrl-C to stop)");

    match run_for {
        Some(secs) => {
            tokio::select! {
                _ = shutdown_signal() => {},
                _ = tokio::time::sleep(Duration::from_secs(secs)) => {},
            }
        }
        None => shutdown_signal().await,
    }

    println!("\nstopping…");
    let stats = bridge.pipeline.stats();
    println!(
        "received={} accepted={} rejected={} recorded={} gaps={} duplicates={} sink_errors={}",
        stats.received,
        stats.accepted,
        stats.rejected,
        stats.recorded,
        stats.sequence_gaps,
        stats.duplicates,
        stats.sink_errors
    );
    bridge.stop().await;
    println!("stopped cleanly.");
    Ok(())
}
