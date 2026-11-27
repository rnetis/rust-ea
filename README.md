# Forex Quantitative Scalping Engine

A production-oriented, event-driven platform for short-horizon FX and gold
analysis: MetaTrader 5 as the market-data and execution gateway, Rust as the
core engineering language, and **human-confirmed** semi-automatic execution.

This repository currently contains **Phase 1** of the roadmap in
`docs/architecture.md`: the MT5 → Rust market-data reconstruction and recording
engine, plus the interfaces (and compile-time skeletons) for the quantitative
layers that follow.

> No profitability claim is made or implied. Phase 1 asserts operational
> correctness of the data path only.

---

## What is implemented today

| Area | State | Where |
|---|---|---|
| MQL5 gateway EA (ticks, depth, specs, heartbeats, gated execution) | implemented, **not compiled here** (no MetaEditor in this environment) | `mt5/` |
| TCP protocol, JSON + protobuf codecs, HMAC challenge/response | implemented + tested | `crates/mt5-gateway`, `proto/quant/v1/` |
| Normalisation to typed domain events, integer tick prices | implemented + tested | `crates/normalization`, `crates/domain` |
| Data-quality policy, sequence/gap/duplicate tracking | implemented + tested | `crates/ingestion` |
| Append-only JSONL recording, session manifest, deterministic replay | implemented + tested | `crates/persistence`, `applications/replay-cli` |
| Depth availability detection (AVAILABLE / UNAVAILABLE / STALE / INCOMPLETE) | implemented + tested | `crates/orderbook`, `crates/domain` |
| Feed health API, Prometheus metrics, live dashboard | implemented | `crates/monitoring`, `crates/api` |
| PostgreSQL/TimescaleDB schema + optional sink | migrations written; sink **compile-checked only** (no database here) | `migrations/`, `crates/persistence/src/postgres.rs` |
| Feature engine, volatility, regime, nonlinear, forecasting, calibration, decision, risk, approval, execution, backtest | **skeleton only** — interfaces in `quant-domain`, no behaviour | `crates/*` |

Deliberately absent: any automatic order submission, any forecasting, any
position sizing. The risk and approval layers do not exist yet, so the gateway
cannot be handed an order by this build.

---

## Quick start

```bash
# 1. build
cargo build --workspace

# 2. shared secret for the gateway link (32+ random bytes)
export QUANT_GATEWAY_SECRET="$(openssl rand -hex 32)"

# 3. start the bridge (Phase 1 service)
cargo run -p quant-mt5-bridge -- --config configs/default.toml

# 4. in another shell: drive it with the deterministic simulated gateway
cargo run -p quant-sim-client -- --secret "$QUANT_GATEWAY_SECRET" \
    --duration-secs 10 --rate-ms 100 --depth --disconnect-after-secs 4
```

Open <http://127.0.0.1:8080/> for the feed dashboard, `/metrics` for Prometheus
and `/api/v1/health` for JSON.

Verify a recording afterwards:

```bash
cargo run -p quant-replay-cli -- --dir data/recordings/<session> --strict
```

To use the real terminal instead of the simulator, install the EA — see
`docs/mt5-gateway.md` — and set `InpAuthSecret` to the same
`QUANT_GATEWAY_SECRET`.

---

## Repository layout

```
crates/                 Rust libraries (one responsibility each)
  common/               config, generated protobuf, time, logging
  domain/               typed market data, prices as i64 ticks, layer traits
  mt5-gateway/          wire types, codecs, auth, session, simulated gateway
  normalization/        wire text -> domain events, contract-spec registry
  ingestion/            validation, sequencing, recording pipeline
  orderbook/            per-symbol depth registry with availability states
  persistence/          JSONL recording, replay, optional Postgres sink
  monitoring/           health counters, Prometheus text, alerts
  api/                  loopback HTTP: health, instruments, metrics, dashboard
  feature-engine/ …     Phase 2-7 skeletons (interfaces only)
applications/
  mt5-bridge/           the Phase 1 service (library + bin)
  sim-client/           deterministic stand-in for the MT5 EA
  replay-cli/           recording verification and deterministic replay
  quant-server/         Phase 2+ engine process (reports its own status only)
mt5/                    MQL5 gateway EA and includes
migrations/             PostgreSQL/TimescaleDB schema
proto/quant/v1/         canonical protobuf schema
configs/                TOML configuration
integration-tests/      Phase 1 acceptance tests
```

---

## Design decisions locked in

1. **MQL5 is a gateway, nothing more.** No forecasting, sizing or risk logic in
   the EA. The EA cannot invent a trade: it only forwards data, and it submits
   an order only when handed a request carrying `proposal_id` +
   `proposal_hash` + `idempotency_key` — and only when execution is explicitly
   enabled.
2. **Integer ticks and decimal arithmetic in the execution path.** A price is an
   `i64` count of the broker's `SYMBOL_TRADE_TICK_SIZE`. Sub-tick prices are
   rejected, not rounded. `f64` is used for statistics only.
3. **Risk and approval stay independent of forecasting.** The traits in
   `crates/domain/src/traits.rs` make it impossible for a `Forecaster` to reach
   the execution gateway: `ExecutionGateway::submit` takes an `ApprovedOrder`,
   never a forecast. Risk sizing uses broker tick value / contract size.
4. **The recording is the source of truth.** Raw events are appended before
   anything derived sees them; a sink failure stops fan-out. Derived series must
   be reproducible from the recording.
5. **Depth unavailability is a first-class state.** MT5 market depth is
   broker-dependent; `UNAVAILABLE` is recorded explicitly and never substituted
   with fabricated liquidity.
6. **Fail closed.** Unknown symbols, stale quotes, clock skew, crossed quotes,
   sequence duplicates, expired proposals and disabled execution all produce an
   explicit rejection that is archived and counted.

---

## Verification

```bash
cargo fmt --all -- --check                              # formatting is enforced
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked                         # unit + acceptance tests
cargo check -p quant-persistence --features postgres    # optional sink
cargo build --workspace --release --locked              # deployable artefacts
```

The toolchain is pinned in `rust-toolchain.toml`, and
`.github/workflows/ci.yml` runs exactly the commands above on every push and
pull request, so a green CI run and a green local run mean the same thing.

The Phase 1 acceptance criterion — *record a session, disconnect, reconnect,
recover the feed, verify ordering, replay deterministically* — is automated in
`integration-tests/tests/phase1_acceptance.rs` and described in
`docs/phase1-acceptance.md`.

Not verified in this environment: the MQL5 EA has not been compiled or run
against a terminal; the Postgres sink has not been exercised against a live
database; the dashboard HTML has not been visually reviewed.

---

## Operating it

[`docs/production.md`](docs/production.md) is the runbook: release artefact and
toolchain pin, secret handling (no fallback — the environment variable is
required, and a secret under 16 bytes is refused), loopback-only exposure,
SIGTERM/SIGINT graceful shutdown with a flushed recording, the health/metrics
alert table, disk-full behaviour, session-directory uniqueness, retention, and
upgrade/rollback. Startup validation now rejects a non-loopback listener unless
`wire.allow_non_loopback = true` is set deliberately.

---

## Next phases

Phase 2 (features) builds on the recorded event log only: nothing derived may
invent data the gateway did not deliver. See `docs/architecture.md` for the
crate-level plan and `applications/quant-server` for the current status matrix.
