# Phase 1 acceptance test

> Record a continuous session, disconnect MT5, reconnect, recover the feed,
> verify timestamp ordering, and replay the recorded events deterministically.

## Automated

`integration-tests/tests/phase1_acceptance.rs` (run with
`cargo test -p quant-integration-tests`) starts a real bridge on an ephemeral
port and drives it with the same client the simulated EA uses. Four tests:

| Test | Proves |
|---|---|
| `records_a_session_recovers_from_disconnect_and_replays_deterministically` | 20 quotes → TCP drop → reconnect → 10 more quotes are all archived; 0 gaps, 0 duplicates, 0 sink errors; ordering clean; digest stable across loads; every record converts back to a domain event; two-tick spread preserved |
| `a_wrong_shared_secret_is_refused` | a bad MAC is refused, counted as an auth failure, and nothing is recorded |
| `protobuf_sessions_record_the_same_events_as_json` | the protobuf path carries the same events, including a depth snapshot with `AVAILABLE` status and both levels |
| `stale_quotes_are_archived_but_rejected` | stale quotes are stored with `accepted: false` and `STALE_SOURCE`, are not published, and appear in the rejected counter |

Each run uses a temporary recording directory; nothing is written to `data/`.

## Manual (with the simulator)

```bash
export QUANT_GATEWAY_SECRET="$(openssl rand -hex 32)"

cargo run -p quant-mt5-bridge -- --config configs/default.toml &
cargo run -p quant-sim-client -- --secret "$QUANT_GATEWAY_SECRET" \
    --duration-secs 4 --rate-ms 100 --depth --disconnect-after-secs 2 --seed 42
curl -s localhost:8080/api/v1/health | jq '.status, .events'
kill -INT %1

cargo run -p quant-replay-cli -- --dir data/recordings/<session> --strict
```

Expected shape of the run (observed in this repository):

```
status=down sessions=2 received=176 accepted=176 gaps=0 duplicates=0 sink_errors=0

records          : 176
streams          : 8                 (4 symbols × quote/book)
out-of-order     : 0
duplicate ids    : 0
digest stable    : yes
replayed         : 176 events (176 accepted, 0 rejected)
replay gaps      : 0 (duplicates 0)
verdict matches  : 176 (0 differ from the recorded verdict)
result           : OK
```

`status=down` is correct after the client disconnects: no gateway session is
active. During streaming it reads `ok`.

## Manual (with a real terminal)

1. Start the bridge with `configs/default.toml` and the production secret.
2. Attach `QuantGateway.mq5` with the same `InpAuthSecret`; watch for
   `[quant] gateway ready: 4 symbols, execution disabled` in the Experts log.
3. Confirm the dashboard shows four instruments with fresh quote ages and a depth
   status of `AVAILABLE` or `UNAVAILABLE` — never blank.
4. Detach the EA (or stop the terminal), reattach it, and confirm `sessions` in
   `/api/v1/health` increments while events keep being recorded.
5. Stop with Ctrl-C and run `replay-cli` on the session directory.

## What this does not prove

* That the MQL5 EA compiles and behaves against a live terminal (it is not
  compiled in this environment).
* That the recorded data is free of broker-side feed defects — only that defects
  which the pipeline can see (staleness, spread, gaps, duplicates, crossed
  quotes) are detected and archived with flags.
* Anything about trading performance: no forecasting or execution exists yet.
