//! The Phase 1 service: MT5 gateway -> normalisation -> validation -> recording.
//!
//! Responsibilities are strictly separated:
//!   * `quant-mt5-gateway` owns the protocol and authentication,
//!   * `quant-normalization` turns wire text into typed domain events,
//!   * `quant-ingestion` validates, sequences and records,
//!   * `quant-persistence` owns the append-only recording,
//!   * `quant-api` exposes health only.
//!
//! No forecasting, sizing or execution logic exists in this process yet, and the
//! gateway has no way to submit an order through it: the only execution message
//! in the protocol is an outbound request that Phase 6 will construct from an
//! approval-bound `ApprovedOrder`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use quant_common::config::Config;
use quant_common::time::now_wall_ns;
use quant_domain::market::{BookStatus, MarketPayload};
use quant_domain::price::PriceScale;
use quant_domain::{InstrumentSpec, Symbol};
use quant_event_bus::EventBus;
use quant_ingestion::quality::QualityPolicy;
use quant_ingestion::sequence::SequenceVerdict;
use quant_ingestion::{EventSink, IngestionPipeline};
use quant_monitoring::HealthRegistry;
use quant_mt5_gateway::auth::{Authenticator, MIN_SECRET_BYTES};
use quant_mt5_gateway::session::{Session, SessionConfig, SessionError};
use quant_mt5_gateway::wire::{ClientMsg, ServerMsg, SCHEMA_VERSION};
use quant_normalization::{Normalizer, SpecRegistry};
use quant_orderbook::BookRegistry;
use quant_persistence::jsonl::default_session_directory;
use quant_persistence::{JsonlEventLog, SessionManifest};

/// Shared state for one gateway connection.
#[derive(Clone)]
struct Ctx {
    health: Arc<HealthRegistry>,
    pipeline: Arc<IngestionPipeline>,
    normalizer: Arc<Normalizer>,
    books: Arc<Mutex<BookRegistry>>,
    auth: Authenticator,
    max_frame_bytes: usize,
    handshake_timeout_ms: u64,
    idle_timeout_ms: u64,
    /// Per-symbol `(max_spread_ticks, max_slippage_points)` from configuration.
    limits: Arc<BTreeMap<String, (u32, u32)>>,
}

/// A running bridge. Dropping it without `stop()` leaves tasks running.
pub struct Bridge {
    pub listen_addr: SocketAddr,
    pub api_addr: Option<SocketAddr>,
    pub recording_dir: PathBuf,
    pub account_alias: String,
    pub health: Arc<HealthRegistry>,
    pub pipeline: Arc<IngestionPipeline>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Continue,
    Close,
}

impl Bridge {
    /// Build every component, bind the listener and start serving.
    pub async fn start(config: &Config) -> anyhow::Result<Self> {
        let secret = config
            .auth
            .resolve_secret()
            .context("gateway shared secret is not configured")?;
        // A short secret is an HMAC key of negligible strength: refuse it rather
        // than run a link whose authentication can be brute-forced offline.
        if secret.len() < MIN_SECRET_BYTES {
            anyhow::bail!(
                "gateway shared secret is {} bytes; at least {MIN_SECRET_BYTES} are required \
                 (generate one with `openssl rand -hex 32`)",
                secret.len()
            );
        }
        if std::env::var(&config.auth.shared_secret_env)
            .map(|v| v.is_empty())
            .unwrap_or(true)
        {
            tracing::warn!(
                env = %config.auth.shared_secret_env,
                "shared secret came from the configuration fallback, not the environment; \
                 this configuration must not be used against a live account"
            );
        }

        // --- contract specifications (broker values, then configured ceilings)
        let mut registry = SpecRegistry::new();
        let mut specs = Vec::new();
        let mut limits = BTreeMap::new();
        for inst in &config.instruments {
            let symbol = Symbol::new(&inst.symbol)
                .with_context(|| format!("invalid instrument symbol `{}`", inst.symbol))?;
            let scale = PriceScale::new(inst.tick_size, inst.digits.clamp(0, 12) as u8)
                .with_context(|| format!("{}: invalid tick size", inst.symbol))?;
            let max_spread = inst
                .max_spread_ticks
                .unwrap_or(config.quality.max_spread_ticks);
            let max_slippage = inst.max_slippage_points.unwrap_or(20);
            let spec = InstrumentSpec::new(
                symbol,
                inst.description.clone(),
                scale,
                inst.contract_size,
                inst.tick_value,
                inst.min_volume,
                inst.max_volume,
                inst.volume_step,
                inst.account_currency.clone(),
                inst.depth_available,
                max_spread,
                max_slippage,
                "mt5".to_string(),
                0,
            )
            .with_context(|| format!("{}: invalid contract specification", inst.symbol))?;
            limits.insert(inst.symbol.clone(), (max_spread, max_slippage));
            registry.insert(spec.clone());
            specs.push(spec);
        }

        // --- recording
        let recording_dir = default_session_directory(&config.recording.directory);
        let log = Arc::new(
            JsonlEventLog::create(&recording_dir, config.recording.max_file_bytes)
                .with_context(|| format!("cannot open recording in {}", recording_dir.display()))?,
        );
        let manifest = SessionManifest::new(
            &config.account_alias,
            config.wire.codec.as_str(),
            specs.first().map(|s| s.broker.as_str()).unwrap_or(""),
            &specs,
            now_wall_ns(),
        );
        manifest
            .write(&recording_dir)
            .with_context(|| format!("cannot write {}", recording_dir.display()))?;

        // --- ingestion
        let bus = EventBus::new(8_192);
        let policy = QualityPolicy {
            stale_quote_ms: config.quality.stale_quote_ms,
            stale_book_ms: config.quality.stale_book_ms,
            max_quote_age_ms: config.quality.max_quote_age_ms,
            max_clock_skew_ms: config.auth.max_clock_skew_ms,
            default_max_spread_ticks: config.quality.max_spread_ticks,
        };
        let pipeline = Arc::new(IngestionPipeline::new(
            config.account_alias.clone(),
            log.clone(),
            Some(bus),
            policy,
            config.wire.reorder_window,
        ));

        // --- health
        let health = Arc::new(HealthRegistry::new(config.quality.stale_quote_ms));
        health.set_environment(config.wire.codec.as_str(), &log.describe());
        for spec in &specs {
            health.register_instrument(spec.symbol.as_str(), spec.depth_available);
        }

        // --- protocol
        let auth = Authenticator::new(
            secret,
            Duration::from_millis(config.auth.nonce_ttl_ms),
            config.auth.max_auth_attempts,
        )
        .context("invalid authentication configuration")?;

        let listener = TcpListener::bind(&config.wire.listen)
            .await
            .with_context(|| format!("cannot bind {}", config.wire.listen))?;
        let listen_addr = listener.local_addr()?;

        let ctx = Ctx {
            health: health.clone(),
            pipeline: pipeline.clone(),
            normalizer: Arc::new(Normalizer::new(registry)),
            books: Arc::new(Mutex::new(BookRegistry::new(config.quality.stale_book_ms))),
            auth,
            max_frame_bytes: config.wire.max_frame_bytes,
            handshake_timeout_ms: config.wire.handshake_timeout_ms,
            idle_timeout_ms: config.wire.idle_timeout_ms,
            limits: Arc::new(limits),
        };

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut tasks = Vec::new();

        // --- gateway accept loop
        {
            let ctx = ctx.clone();
            let mut rx = shutdown_rx.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        changed = rx.changed() => {
                            if changed.is_err() || *rx.borrow() { break; }
                        }
                        accepted = listener.accept() => {
                            match accepted {
                                Ok((stream, peer)) => {
                                    let ctx = ctx.clone();
                                    tokio::spawn(async move { serve_connection(ctx, stream, peer).await });
                                }
                                Err(err) => tracing::warn!(error = %err, "gateway accept failed"),
                            }
                        }
                    }
                }
                tracing::info!("gateway listener stopped");
            }));
        }

        // --- periodic durability barrier
        {
            let log = log.clone();
            let interval = Duration::from_millis(config.recording.flush_interval_ms.max(50));
            let mut rx = shutdown_rx.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        changed = rx.changed() => {
                            if changed.is_err() || *rx.borrow() { break; }
                        }
                        _ = tokio::time::sleep(interval) => {
                            if let Err(err) = log.flush().await {
                                tracing::error!(error = %err, "recording flush failed");
                            }
                        }
                    }
                }
            }));
        }

        // --- health API (loopback only)
        let mut api_addr = None;
        let api_port: u16 = config
            .health
            .listen
            .rsplit(':')
            .next()
            .and_then(|p| p.parse().ok())
            .unwrap_or(0);
        if api_port != 0 {
            let api_listener = TcpListener::bind(&config.health.listen)
                .await
                .with_context(|| format!("cannot bind health API on {}", config.health.listen))?;
            api_addr = Some(api_listener.local_addr()?);
            let state = quant_api::AppState {
                health: health.clone(),
                instruments: Arc::new(specs.iter().map(instrument_info).collect::<Vec<_>>()),
                account_alias: config.account_alias.clone(),
                codec: config.wire.codec.as_str().to_string(),
                recording_dir: recording_dir.display().to_string(),
                software_version: format!("mt5-bridge {}", env!("CARGO_PKG_VERSION")),
            };
            let mut rx = shutdown_rx.clone();
            tasks.push(tokio::spawn(async move {
                let server = quant_api::serve(api_listener, state);
                tokio::select! {
                    changed = rx.changed() => {
                        let _ = changed;
                    }
                    result = server => {
                        if let Err(err) = result {
                            tracing::error!(error = %err, "health API stopped");
                        }
                    }
                }
            }));
        }

        tracing::info!(
            %listen_addr,
            api = ?api_addr,
            recording = %recording_dir.display(),
            symbols = %specs.iter().map(|s| s.symbol.as_str().to_string()).collect::<Vec<_>>().join(","),
            "bridge started"
        );

        Ok(Self {
            listen_addr,
            api_addr,
            recording_dir,
            account_alias: config.account_alias.clone(),
            health,
            pipeline,
            shutdown_tx,
            tasks,
        })
    }

    /// Flush the recording and stop every background task.
    pub async fn stop(self) {
        let _ = self.shutdown_tx.send(true);
        for task in self.tasks {
            let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
        }
        if let Err(err) = self.pipeline.flush().await {
            tracing::error!(error = %err, "final flush failed");
        }
    }
}

fn instrument_info(spec: &InstrumentSpec) -> quant_api::InstrumentInfo {
    quant_api::InstrumentInfo {
        symbol: spec.symbol.to_string(),
        digits: spec.scale.digits(),
        tick_size: spec.scale.tick_size().to_string(),
        contract_size: spec.contract_size.to_string(),
        tick_value: spec.tick_value.to_string(),
        min_volume: spec.min_volume.to_string(),
        max_volume: spec.max_volume.to_string(),
        volume_step: spec.volume_step.to_string(),
        account_currency: spec.account_currency.clone(),
        depth_available: spec.depth_available,
    }
}

async fn serve_connection(ctx: Ctx, stream: tokio::net::TcpStream, peer: SocketAddr) {
    let config = SessionConfig {
        auth: ctx.auth.clone(),
        max_frame_bytes: ctx.max_frame_bytes,
        handshake_timeout: Duration::from_millis(ctx.handshake_timeout_ms),
        idle_timeout: Duration::from_millis(ctx.idle_timeout_ms),
    };

    let mut session = match Session::accept(stream, config).await {
        Ok(session) => session,
        Err(SessionError::Auth(reason)) => {
            ctx.health.on_auth_failure();
            tracing::warn!(%peer, reason, "gateway authentication refused");
            return;
        }
        Err(err) => {
            tracing::warn!(%peer, error = %err, "gateway handshake failed");
            return;
        }
    };

    ctx.health.on_session_open();
    let info = session.info().clone();
    tracing::info!(%peer, account = %info.account_alias, client = %info.client_name, "gateway connected");

    loop {
        match session.next_msg().await {
            Ok(Some(msg)) => {
                if dispatch(&ctx, &mut session, msg).await == Action::Close {
                    break;
                }
            }
            Ok(None) => {
                tracing::info!(%peer, messages = session.messages_received(), "gateway closed the connection");
                break;
            }
            Err(err) => {
                tracing::warn!(%peer, error = %err, "gateway session ended");
                break;
            }
        }
    }

    ctx.health.on_session_close();
    session.shutdown("session closed").await;
}

async fn dispatch(ctx: &Ctx, session: &mut Session, msg: ClientMsg) -> Action {
    match msg {
        ClientMsg::Hello { .. } | ClientMsg::Auth { .. } => {
            // Already handled by the handshake; a second one is a protocol error.
            let _ = ack(
                session,
                "handshake",
                None,
                "rejected",
                "already authenticated",
            )
            .await;
            Action::Close
        }

        ClientMsg::SymbolSpec { spec, .. } => {
            match ctx.normalizer.spec_from_wire(&spec, now_wall_ns()) {
                Ok(mut parsed) => {
                    if let Some((spread, slippage)) = ctx.limits.get(parsed.symbol.as_str()) {
                        parsed.max_spread_ticks = *spread;
                        parsed.max_slippage_points = *slippage;
                    }
                    let symbol = parsed.symbol.clone();
                    let depth = parsed.depth_available;
                    ctx.normalizer.insert_spec(parsed);
                    ctx.health.register_instrument(symbol.as_str(), depth);
                    ctx.books
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .ensure(&symbol, depth);
                    tracing::info!(symbol = %symbol, depth_available = depth, "contract specification registered");
                    let _ = ack(session, "symbol_spec", None, "ok", "").await;
                }
                Err(err) => {
                    tracing::warn!(error = %err, "rejected contract specification");
                    let _ = ack(session, "symbol_spec", None, "rejected", &err.to_string()).await;
                }
            }
            Action::Continue
        }

        ClientMsg::Quote { .. } => {
            // Fire-and-forget: a per-tick acknowledgement would double the
            // message rate for no operational benefit. Liveness is visible in
            // the health dashboard and in the EA's own counters.
            let event = match ctx.normalizer.quote_from(&msg) {
                Ok(event) => event,
                Err(err) => {
                    tracing::warn!(error = %err, "rejected quote");
                    return Action::Continue;
                }
            };
            let Ok(spec) = ctx.normalizer.spec_for(event.symbol.as_str()) else {
                return Action::Continue;
            };
            let (bid, ask) = match &event.payload {
                MarketPayload::Quote(q) => (q.bid.as_i64(), q.ask.as_i64()),
                _ => (0, 0),
            };
            let symbol = event.symbol.to_string();
            let source_time_ns = event.source_time_ns;

            let outcome = ctx.pipeline.handle(event, &spec).await;
            ctx.health
                .on_quote(&symbol, bid, ask, source_time_ns, outcome.accepted);
            report_outcome(ctx, &outcome);
            Action::Continue
        }

        ClientMsg::BookSnapshot { .. } => {
            let event = match ctx.normalizer.book_from(&msg) {
                Ok(event) => event,
                Err(err) => {
                    tracing::warn!(error = %err, "rejected book snapshot");
                    return Action::Continue;
                }
            };
            let Ok(spec) = ctx.normalizer.spec_for(event.symbol.as_str()) else {
                return Action::Continue;
            };
            let (symbol, status, source_time_ns) = match &event.payload {
                MarketPayload::BookSnapshot(b) => {
                    let status = b.status;
                    let mut books = ctx.books.lock().unwrap_or_else(|p| p.into_inner());
                    if let Err(err) = books.apply(b) {
                        tracing::warn!(error = %err, symbol = %b.symbol, "book snapshot refused");
                    }
                    (b.symbol.to_string(), status, event.source_time_ns)
                }
                _ => return Action::Continue,
            };

            ctx.health.on_book(&symbol, status, source_time_ns);
            let outcome = ctx.pipeline.handle(event, &spec).await;
            report_outcome(ctx, &outcome);
            Action::Continue
        }

        ClientMsg::BookUnavailable { .. } => {
            let event = match ctx.normalizer.book_unavailable_from(&msg) {
                Ok(event) => event,
                Err(err) => {
                    tracing::warn!(error = %err, "rejected depth-availability report");
                    return Action::Continue;
                }
            };
            let Ok(spec) = ctx.normalizer.spec_for(event.symbol.as_str()) else {
                return Action::Continue;
            };
            let (symbol, reason) = match &event.payload {
                MarketPayload::BookUnavailable { reason } => (event.symbol.clone(), reason.clone()),
                _ => return Action::Continue,
            };
            ctx.health.on_book(
                symbol.as_str(),
                BookStatus::Unavailable,
                event.source_time_ns,
            );
            tracing::info!(symbol = %symbol, %reason, "broker reports no market depth");
            let outcome = ctx.pipeline.handle(event, &spec).await;
            report_outcome(ctx, &outcome);
            Action::Continue
        }

        ClientMsg::Heartbeat {
            client_time_ns,
            events_sent,
            events_dropped,
            ..
        } => {
            tracing::debug!(
                client_time_ns,
                events_sent,
                events_dropped,
                "gateway heartbeat"
            );
            let _ = session
                .send(&ServerMsg::Ping {
                    server_time_ns: now_wall_ns(),
                })
                .await;
            let _ = ack(session, "heartbeat", None, "ok", "").await;
            Action::Continue
        }

        ClientMsg::ExecutionReport { .. } => {
            match ctx.normalizer.record_execution_report(&msg) {
                Ok(report) => {
                    tracing::warn!(
                        proposal_id = %report.proposal_id,
                        status = %report.status,
                        "execution report received; the execution engine is not part of Phase 1"
                    );
                    let _ = ack(session, "execution_report", None, "ok", "recorded").await;
                }
                Err(err) => {
                    let _ = ack(
                        session,
                        "execution_report",
                        None,
                        "rejected",
                        &err.to_string(),
                    )
                    .await;
                }
            }
            Action::Continue
        }

        ClientMsg::Bye { reason } => {
            tracing::info!(?reason, "gateway said goodbye");
            Action::Close
        }
    }
}

fn report_outcome(ctx: &Ctx, outcome: &quant_ingestion::IngestOutcome) {
    ctx.health.on_ingest(
        outcome.accepted,
        outcome.recorded,
        !outcome.recorded,
        matches!(outcome.sequence, SequenceVerdict::Gap { .. }),
        matches!(outcome.sequence, SequenceVerdict::Duplicate { .. }),
    );
    if matches!(outcome.sequence, SequenceVerdict::Gap { .. }) {
        tracing::warn!(?outcome.sequence, event_id = outcome.event_id, "sequence gap");
    }
}

async fn ack(
    session: &mut Session,
    ref_msg_type: &str,
    ref_seq: Option<u64>,
    status: &str,
    detail: &str,
) -> Result<(), SessionError> {
    session
        .send(&ServerMsg::Ack {
            ref_msg_type: ref_msg_type.to_string(),
            ref_seq,
            status: status.to_string(),
            detail: detail.to_string(),
        })
        .await
}

/// Wire protocol version this build speaks, re-exported for the CLI banner.
pub const PROTOCOL_VERSION: u32 = SCHEMA_VERSION;
