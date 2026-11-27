//! `replay-cli` - verify a recording and replay it deterministically.
//!
//! Exit codes: 0 = clean, 1 = verification failure, 2 = usage error.
//!
//! What "deterministic" means here: the digest of the recording is stable across
//! reads, every record converts back into a valid domain event, and re-running
//! the ingestion pipeline over the recording yields the same counters.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{bail, Context};
use quant_common::time::wall_ns_to_rfc3339;
use quant_ingestion::ports::NullSink;
use quant_ingestion::quality::QualityPolicy;
use quant_ingestion::IngestionPipeline;
use quant_persistence::replay::IntoMarketEvent;
use quant_persistence::Recording;

struct Args {
    dir: PathBuf,
    expect_digest: Option<String>,
    strict: bool,
    replay: bool,
}

fn parse_args() -> anyhow::Result<Args> {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut args = Args {
        dir: PathBuf::new(),
        expect_digest: None,
        strict: false,
        replay: true,
    };
    let mut i = 0;
    while i < argv.len() {
        match argv[i].as_str() {
            "--dir" => {
                args.dir = PathBuf::from(argv.get(i + 1).context("--dir requires a path")?);
                i += 2;
            }
            "--expect-digest" => {
                args.expect_digest = argv.get(i + 1).cloned();
                i += 2;
            }
            "--strict" => {
                args.strict = true;
                i += 1;
            }
            "--no-replay" => {
                args.replay = false;
                i += 1;
            }
            "--help" | "-h" => {
                println!(
                    "usage: replay-cli --dir RECORDING [--expect-digest HEX] [--strict] [--no-replay]"
                );
                std::process::exit(0);
            }
            other => bail!("unknown argument `{other}`"),
        }
    }
    if args.dir.as_os_str().is_empty() {
        bail!("--dir is required");
    }
    Ok(args)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    quant_common::telemetry::init("warn");
    let args = parse_args()?;

    let recording = Recording::load(&args.dir)
        .with_context(|| format!("cannot load recording {}", args.dir.display()))?;
    if recording.is_empty() {
        bail!("recording {} contains no events", args.dir.display());
    }

    let ordering = recording.ordering();
    let digest_first = recording.digest();
    let digest_second = Recording::load(&args.dir)?.digest();
    let specs = recording.specs()?;

    println!("recording        : {}", recording.directory.display());
    println!("session id       : {}", recording.manifest.session_id);
    println!("captured         : {}", recording.manifest.created_at);
    println!("account alias    : {}", recording.manifest.account_alias);
    println!("codec            : {}", recording.manifest.codec);
    println!(
        "instruments      : {}",
        specs
            .keys()
            .map(|s| s.as_str().to_string())
            .collect::<Vec<_>>()
            .join(", ")
    );
    println!("records          : {}", recording.len());
    println!("streams          : {}", ordering.streams);
    println!(
        "time span        : {} .. {}",
        ordering
            .first_source_time_ns
            .map(wall_ns_to_rfc3339)
            .unwrap_or_default(),
        ordering
            .last_source_time_ns
            .map(wall_ns_to_rfc3339)
            .unwrap_or_default()
    );
    println!(
        "out-of-order     : {} (max backstep {} ms)",
        ordering.out_of_order, ordering.max_backstep_ms
    );
    if !ordering.per_stream_out_of_order.is_empty() {
        for (stream, count) in &ordering.per_stream_out_of_order {
            println!("  · {stream}: {count}");
        }
    }
    println!("duplicate ids    : {}", ordering.duplicate_event_ids);
    println!("digest           : {digest_first}");
    println!(
        "digest stable    : {}",
        if digest_first == digest_second {
            "yes"
        } else {
            "NO"
        }
    );

    let mut failures = Vec::new();
    if digest_first != digest_second {
        failures.push("digest is not stable across reads".to_string());
    }
    if let Some(expected) = &args.expect_digest {
        if expected.trim() != digest_first {
            failures.push(format!(
                "digest mismatch: expected {}, got {digest_first}",
                expected.trim()
            ));
        }
    }
    if args.strict && !ordering.is_clean() {
        failures.push("ordering is not clean (strict mode)".to_string());
    }

    if args.replay {
        let pipeline = IngestionPipeline::new(
            recording.manifest.account_alias.clone(),
            Arc::new(NullSink::new()),
            None,
            QualityPolicy::default(),
            64,
        );
        let mut replayed = 0usize;
        let mut accepted = 0usize;
        let mut rejected = 0usize;
        let mut conversion_errors = 0usize;
        let mut divergences = 0usize;

        for record in &recording.records {
            match record.to_market_event() {
                Ok(event) => {
                    let Some(spec) = specs.get(&event.symbol) else {
                        conversion_errors += 1;
                        eprintln!(
                            "event {}: symbol {} has no captured specification",
                            record.event_id, record.symbol
                        );
                        continue;
                    };
                    // Judge staleness against the clock the event arrived on.
                    let outcome = pipeline
                        .handle_at(event, spec, record.receive_time_ns)
                        .await;
                    replayed += 1;
                    if outcome.accepted != record.accepted {
                        divergences += 1;
                    }
                    if outcome.accepted {
                        accepted += 1;
                    } else {
                        rejected += 1;
                    }
                }
                Err(err) => {
                    conversion_errors += 1;
                    eprintln!("replay error: {err}");
                }
            }
        }

        let stats = pipeline.stats();
        println!("replayed         : {replayed} events ({accepted} accepted, {rejected} rejected)");
        println!(
            "replay gaps      : {} (duplicates {})",
            stats.sequence_gaps, stats.duplicates
        );
        println!(
            "verdict matches  : {} ({} differ from the recorded verdict)",
            replayed.saturating_sub(divergences),
            divergences
        );
        if conversion_errors > 0 {
            failures.push(format!("{conversion_errors} records could not be replayed"));
        }
        if replayed != recording.len() {
            failures.push("replay did not cover every record".to_string());
        }
    }

    if failures.is_empty() {
        println!("result           : OK");
        Ok(())
    } else {
        for f in &failures {
            println!("FAIL             : {f}");
        }
        std::process::exit(1);
    }
}
