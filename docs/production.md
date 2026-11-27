# Running this in production

This is the operational runbook for the Phase 1 service (`mt5-bridge`). It
describes how to deploy it, what it guarantees at runtime, what to alert on, and
what is deliberately out of scope for this phase.

Nothing here replaces a staged rollout: run against a demo account before a live
account, and keep the acceptance test below in the release checklist.

---

## 1. Release artefact

```bash
rustup show                       # must match rust-toolchain.toml
cargo build --release --locked
# binaries
target/release/mt5-bridge
target/release/quant-sim-client
target/release/quant-replay-cli
```

`--locked` is mandatory: `Cargo.lock` is committed and CI builds exactly those
versions. The release profile uses thin LTO with one codegen unit, and keeps
integer overflow checks enabled because prices and risk are integer arithmetic.

Verify the artefact before deploying:

```bash
target/release/mt5-bridge --version      # prints version + protocol version
cargo test --workspace --locked          # 124 unit + acceptance tests
cargo clippy --workspace --all-targets --locked -- -D warnings
```

---

## 2. Configuration and secrets

The bridge reads one TOML file (`configs/default.toml` by default) and one
secret from the environment.

* **Secret.** `auth.shared_secret_env` names the variable (default
  `QUANT_GATEWAY_SECRET`). It must be at least 16 bytes; the bridge refuses to
  start otherwise. Generate it with `openssl rand -hex 32` and enter the same
  value in the EA's `InpAuthSecret`.
* **No fallback.** `configs/default.toml` sets `allow_insecure_dev_secret =
  false` and defines no fallback secret, so a missing environment variable is a
  startup error, not a quiet downgrade. `--dev` is the only path that uses the
  embedded development secret, and it logs a warning while doing so.
* **Never commit the secret.** Keep it in the service manager's environment, a
  root-owned `EnvironmentFile` (mode `0600`), or your container secret store.
  The repository ignores `.env`, `.env.*` and `configs/secrets.toml`.
* **Config is validated on load.** Startup fails on: non-loopback listeners
  without `wire.allow_non_loopback = true`, zero timeouts, duplicate symbols,
  non-positive tick size / point / contract size / volume step, inconsistent
  volume bounds, `digits` outside 0..=12, and `max_quote_age_ms` shorter than
  `stale_quote_ms`.

Contract specifications in the TOML are reference values: the EA's
`SymbolInfoDouble` / `SymbolInfoInteger` values replace them when the gateway
registers a symbol.

---

## 3. Network exposure

The gateway socket and the HTTP surface are loopback-only by design.

| Surface | Default | Exposure |
|---|---|---|
| EA → bridge | `127.0.0.1:5555` | never exposed; HMAC-authenticated, nonce + clock-skew bounded |
| health API | `127.0.0.1:8080` | read-only, **no authentication** — keep it on loopback |

Do not set `allow_non_loopback = true` to "make it reachable". If the MT5
terminal and the bridge must be separated, treat that as an architecture change:
the health API has no authentication and the gateway's threat model assumes a
single host.

Setting `health.listen` to a port of `0` disables the HTTP surface entirely.

---

## 4. Process supervision

The service on SIGINT or SIGTERM logs the signal, stops accepting connections,
flushes and `fsync`s the recording, and exits. A supervisor can therefore restart
it without losing archivable data.

Example systemd unit (paths and user are examples):

```ini
[Unit]
Description=forex-quant mt5-bridge (Phase 1 market data)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=quant
Group=quant
WorkingDirectory=/opt/forex-quant
EnvironmentFile=/etc/forex-quant/bridge.env
ExecStart=/opt/forex-quant/bin/mt5-bridge --config /etc/forex-quant/bridge.toml
Environment=RUST_LOG=info,quant_ingestion=debug
Restart=on-failure
RestartSec=3
KillSignal=SIGTERM
TimeoutStopSec=20

# The recording is the source of truth: give it a real directory, not /tmp.
ReadWritePaths=/var/lib/forex-quant/recordings

NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true

[Install]
WantedBy=multi-user.target
```

Logs go to stdout/stderr as text; the journal or container runtime is
responsible for rotation. `RUST_LOG` overrides the built-in filter
(`info,quant_ingestion=debug`).

---

## 5. Health, metrics and alerting

| Endpoint | Meaning |
|---|---|
| `GET /api/v1/health` (`/health`) | JSON snapshot. **200** = ok/degraded, **503** = down (no gateway session) |
| `GET /metrics` | Prometheus text (`quant_feed_connected`, `quant_quote_age_ms`, `quant_event_sequence_gaps_total`, `quant_sink_errors_total`, …) |
| `GET /api/v1/instruments` | configured contract specifications |
| `GET /api/v1/market/<SYMBOL>` | last known quote/spread and depth state |
| `GET /` | live feed dashboard |

Use `/api/v1/health` for liveness/readiness. It returns 503 only when no gateway
session is active; a session that is connected but not delivering quotes reports
`degraded` with a `STALE_QUOTE:<SYMBOL>` alert, because "connected" alone does
not prove a feed is alive.

Alert on these stable codes from the `alerts` array (also visible on the
dashboard):

| Code | Action |
|---|---|
| `MT5_DISCONNECTED` | terminal/EA is down or the socket was refused; check the EA journal |
| `NO_QUOTE:<SYMBOL>` | symbol never delivered a quote since the last start |
| `STALE_QUOTE:<SYMBOL>` | no quote within `quality.stale_quote_ms` |
| `DEPTH_<STATE>:<SYMBOL>` | broker reports depth support but it is not `AVAILABLE` |
| `RECORDING_ERROR` | the sink failed at least once — **treat as a data-loss event** |

Suggested Prometheus rules:

```yaml
- alert: QuantFeedDisconnected
  expr: quant_feed_connected == 0
  for: 2m
- alert: QuantRecordingErrors
  expr: increase(quant_sink_errors_total[5m]) > 0
- alert: QuantSequenceGaps
  expr: increase(quant_event_sequence_gaps_total[15m]) > 0
```

---

## 6. Storage, retention and disk-full behaviour

* Layout: `data/recordings/<YYYYMMDD-HHMMSS>/session.json` plus one or more
  `events-<stamp>-p<pid>-<n>.jsonl` segments, rotated at
  `recording.max_file_bytes` (256 MiB by default).
* Session directories are never reused. Two starts inside the same second get a
  numeric suffix, so a crash-restart cannot interleave two event streams or
  overwrite a manifest.
* Each append is flushed and the periodic durability task `fsync`s every
  `recording.flush_interval_ms` (500 ms by default).
* **Disk full does not stop the process and does not silently lose data
  invisibly.** The append fails, the event is not published to derived
  consumers, `quant_sink_errors_total` increments and `RECORDING_ERROR` appears.
  A broker feed that is accepted but unrecorded is exactly the situation the
  alert exists for — page on it.
* Retention is an operator decision, not code: archive and prune old session
  directories with your backup tooling. Never prune a session that has not been
  verified with `replay-cli`.

---

## 7. Verifying what was recorded

Run this after every deploy and before archiving a session:

```bash
target/release/quant-replay-cli --dir data/recordings/<session> --strict
# pin the digest in your release notes, then re-verify later:
target/release/quant-replay-cli --dir <session> --strict --expect-digest <hex>
```

Non-zero exit means: the digest is not stable, ordering is not clean under
`--strict`, a record failed to convert back to a domain event, or the replay did
not cover every record. Treat it as a failed release, not a warning.

The Phase 1 acceptance test — record, disconnect, reconnect, recover, verify
ordering, replay deterministically — is automated in
`integration-tests/tests/phase1_acceptance.rs`.

---

## 8. Upgrade and rollback

1. Build and verify the release artefact (section 1).
2. Stop the old process with SIGTERM and wait for a clean exit.
3. Install the new binary, keep the old one for rollback.
4. Start it, then check `/api/v1/health` returns 200 with an active session and
   no `RECORDING_ERROR`.
5. Send a handful of quotes through the EA and confirm the current session
   recorded them.

Rollback is the previous binary plus the previous config; recordings are
append-only and are never rewritten by an upgrade.

---

## 9. What this phase does *not* do

Be explicit with whoever operates this, because these gaps are load-bearing:

* No forecasting, sizing, approval or order submission. The gateway cannot be
  handed an order by this build, and the EA submits only when it receives a
  proposal-bound, explicitly enabled execution request, which nothing produces
  yet.
* The MQL5 EA has not been compiled or run against a terminal in this
  environment, and the Postgres/TimescaleDB sink is compile-checked only — no
  migration has been applied to a live database here.
* The HTTP surface has no authentication (loopback only) and no TLS.
* Raw-log archival to Parquet and the WebSocket stream are later phases.

No profitability claim is made or implied by any part of this service.
