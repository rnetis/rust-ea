# MQL5 gateway installation and behaviour

## Install

1. In MetaEditor, open the terminal's data folder and copy:
   * `mt5/Experts/QuantGateway.mq5` → `MQL5/Experts/`
   * `mt5/Include/QuantGateway/*.mqh` → `MQL5/Include/QuantGateway/`
2. Compile `QuantGateway.mq5` (F7). It uses only standard MQL5 libraries.
3. Attach the EA to **one** chart (any symbol/timeframe) and enable
   **Algo Trading**. The EA does not need DLL imports; sockets are part of the
   standard runtime.
4. Start the bridge first (`cargo run -p quant-mt5-bridge -- --config configs/default.toml`),
   then attach the EA. It reconnects on its own if the bridge restarts.

## Inputs

| Input | Meaning |
|---|---|
| `InpBridgeHost`, `InpBridgePort` | loopback bridge address (default `127.0.0.1:5555`) |
| `InpAuthSecret` | shared secret; must equal `QUANT_GATEWAY_SECRET` (≥ 16 chars) |
| `InpAccountAlias` | internal alias written to every record — never the broker login |
| `InpSymbols` | comma-separated symbol set (default `EURUSD,GBPUSD,USDJPY,XAUUSD`) |
| `InpSubscribeDepth` | request market depth where the broker provides it |
| `InpMaxBookLevels` | levels per side (capped at 20) |
| `InpTimerMs`, `InpHeartbeatMs` | polling interval and heartbeat period |
| `InpEnableExecution` | **off by default**; must stay off until approval + risk exist |
| `InpMagic`, `InpMaxDeviationPoints` | order magic and hard slippage ceiling |

## Sampling: why a timer, not just OnTick

`OnTick()` fires for the chart symbol only. To cover four instruments from one
chart the EA polls `SymbolInfoTick()` for the configured set on a millisecond
timer, and forwards a quote only when `(time_msc, bid, ask)` actually changed.
`OnTick()` additionally samples on the chart symbol's own ticks, so the busiest
symbol is not limited by the timer.

Consequences worth knowing:

* `OnTick()`/`OnTimer()` are not real-time guarantees; the EA is a sampling
  layer, and the recording reflects what it observed.
* Quote timestamps are the broker's `tick.time_msc` (millisecond precision),
  converted to nanoseconds. Messages without a tick stamp (specs, depth
  snapshots) use `TimeGMT()` seconds, which is coarser by design.
* A quote that is internally impossible (`ask <= bid`, non-positive price) is
  dropped and counted, never sent.

## Market depth

* `MarketBookAdd(symbol)` is attempted per symbol when `InpSubscribeDepth` is on.
  If it fails, the EA sends `book_unavailable` with
  `reason = "market_book_add_failed"`.
* With depth disabled it sends `reason = "depth_disabled_by_config"`.
* `OnBookEvent` builds a snapshot of up to `InpMaxBookLevels` levels per side.
  If `MarketBookGet` fails or returns nothing, the EA reports
  `market_book_get_failed` instead of an empty book.
* The bridge stores the status verbatim. `UNAVAILABLE` is a recorded fact; no
  synthetic liquidity is ever inserted.

XAUUSD is treated as a broker-specific gold CFD/spot contract: its digits, tick
size, contract size and tick value all come from `SymbolInfo*` and are recorded
in the session manifest.

## Execution path

Execution is **disabled by default** and the EA refuses requests outright when
`InpEnableExecution = false`, reporting `execution_disabled_in_gateway`.

When enabled, an `execution_request` must carry `proposal_id`, `proposal_hash`
and `idempotency_key`. The EA then:

1. rejects missing hash/key, expired proposals, unknown symbols and volumes below
   the broker minimum (all reported explicitly);
2. normalises volume down to `SYMBOL_VOLUME_STEP`;
3. calls `OrderCheck` before `OrderSend`;
4. selects a filling mode the symbol actually supports;
5. reports `FILLED`, `PARTIAL`, `REJECTED` or `EXPIRED` with the MT5 return code
   and the resulting tickets.

Duplicate idempotency keys are refused from a 32-entry ring buffer, so a replayed
approval cannot place a second order. The EA does not compute risk, size or
prices — it only re-validates terminal-side constraints.

## Known limitations (Phase 1)

* The EA has **not been compiled or run** in the environment where this
  repository was produced (no MetaEditor available). Treat the first run as an
  integration test, not as a verified deployment.
* No multi-terminal support: one EA instance per bridge account alias.
* No protobuf encoding in MQL5; the EA speaks JSON only (the bridge accepts both).
* `OrderCalcProfit`-based monetary verification is part of the Phase 5 risk
  engine, not of the EA.
