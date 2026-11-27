# Architecture

## Layers

```
MT5 terminal ──► QuantGateway.mq5 (sampling + transport only)
                        │  authenticated TCP, loopback
                        ▼
                 mt5-gateway  (framing, codecs, auth, session)
                        │  ClientMsg
                        ▼
                 normalization (text → typed domain events, tick prices)
                        ▼
                 ingestion (quality policy → sequencing → recording)
                        │                    │
                        │                    └─► append-only JSONL (authority)
                        ▼
                  event bus (best-effort fan-out to derived consumers)
                        ▼
             feature engine → regime → forecast → decision → risk → approval
                              (Phase 2-7: interfaces exist, behaviour does not)
```

Four responsibilities stay independent (PRD §26):

| Responsibility | Question | Implemented by |
|---|---|---|
| Market observation | What happened? | `domain::MarketEvent`, `ingestion`, `persistence` |
| Market inference | What is the latent state? | `FeatureCalculator`, `RegimeDetector` (traits only) |
| Forecasting | What are the outcome probabilities? | `Forecaster` (trait only) |
| Decision & execution | Is it worth taking, can we execute safely? | `DecisionPolicy`, `RiskManager`, `ExecutionGateway` (traits only) |

## Crate map

| Crate | Phase | Responsibility | Tested |
|---|---|---|---|
| `quant-common` | 1 | config schema + validation, generated protobuf, time, logging | yes |
| `quant-domain` | 1 | prices as i64 ticks, contract specs, quotes, L2 book, proposals, layer traits | yes |
| `quant-mt5-gateway` | 1 | wire messages, JSON/protobuf codecs, HMAC auth, session, simulated gateway | yes |
| `quant-normalization` | 1 | wire → domain, spec registry, rejecting unknown symbols and sub-tick prices | yes |
| `quant-ingestion` | 1 | quality policy, sequence tracking, append-then-publish pipeline | yes |
| `quant-orderbook` | 1-2 | per-symbol depth registry, availability + staleness | yes |
| `quant-persistence` | 1 | JSONL recording, replay/digest, optional Postgres sink | yes (Postgres compile-only) |
| `quant-monitoring` | 1 | counters, gauges, Prometheus text, alert codes | yes |
| `quant-api` | 1 | loopback HTTP health/instruments/metrics/dashboard | yes |
| `quant-statistics` … `quant-backtest` | 2-7 | skeleton: `PHASE`, `COMPONENT`, fail-closed `NotImplemented` | compiles |

## Data flow invariants

1. **Append before publish.** `IngestionPipeline` writes the record through the
   sink and only then publishes to the event bus. A sink error means the event
   is visible in the counters, not in derived state.
2. **Rejected ≠ dropped.** Events that fail the quality policy are archived with
   `accepted: false` and their flag list, so a data gap is auditable.
3. **Duplicates never move state.** A repeated sequence number is recorded but
   not published, and it never advances the stream's high-water mark.
4. **Prices are exact.** Conversion from text happens once, in
   `quant-normalization`, against the instrument's own tick size. A sub-tick
   price is an error.
5. **Replay uses the recorded clock.** `IngestionPipeline::handle_at` evaluates
   staleness against the event's receive time, so an old recording is not
   re-judged as "stale now".

## Threading and runtime

* Tokio multi-threaded runtime; one task per gateway connection, one accept
  loop, one periodic durability task, one health-API task.
* `std::sync::Mutex` guards the sequencer and the book registry (short critical
  sections, never held across an `await`); the JSONL writer holds its mutex only
  around blocking writes.
* The event bus is `tokio::sync::broadcast` with a bounded capacity; a lagging
  consumer is reported, never allowed to back-pressure ingestion.

## Storage

* **JSONL recording** (`data/recordings/<session>/events-*.jsonl` + `session.json`):
  authoritative raw event log. One JSON object per line, integer tick prices,
  quality verdict, reception stamps. Rotation by size; flushed after each batch.
* **PostgreSQL/TimescaleDB** (`migrations/`): query store for quotes, depth,
  features, regimes, forecasts, proposals, approvals, orders, outcomes and the
  model registry. TimescaleDB is optional — the migration guards itself.
  Parquet archival of the raw log is Phase 2 work.

## Deliberate non-goals in Phase 1

No forecasting, no sizing, no order submission, no model code, no Parquet, no
authentication on the HTTP API (it binds loopback and exposes read-only state),
no WebSocket stream yet. Each is a later phase with its own acceptance criteria.
