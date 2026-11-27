# Gateway protocol (v1)

Loopback TCP between the MQL5 Expert Advisor and the Rust bridge. No external
network exposure is required or supported.

## Framing

| Codec | Used by | Framing |
|---|---|---|
| `json` | MQL5 EA, `sim-client`, debugging | one JSON object per line (`\n`), UTF-8 |
| `protobuf` | Rust peers, production | 4-byte big-endian length prefix + `quant.v1.Envelope` |

The bridge detects the codec from the first byte (`{` → JSON, otherwise
protobuf), so the EA needs no negotiation round trip. Both encodings carry the
same logical messages from `proto/quant/v1/`, and the Rust conversion layer is
tested for lossless round-trips in both directions.

Maximum frame size is `wire.max_frame_bytes` (default 1 MiB). Oversized frames
close the connection rather than being truncated.

## Handshake

```
EA                                    bridge
 |-- hello {client_name, account_alias, codec} -->|
 |<------------ challenge {nonce_hex} ------------|
 |-- auth {nonce_hex, hmac_sha256_hex} ---------->|
 |<------------ auth_ok {session_id} -------------|
 |-- symbol_spec … (one per instrument) --------->|
 |-- book_unavailable / book_snapshot ----------->|
 |-- quote … (stream) --------------------------->|
 |-- heartbeat {events_sent, events_dropped} ---->|
 |<------------ ping / ack -----------------------|
```

Authentication:

```
hmac_sha256_hex = HMAC-SHA256(secret, "QUANT1|" + nonce_hex)
```

* The secret never crosses the wire; it is `QUANT_GATEWAY_SECRET` on the Rust
  side and `InpAuthSecret` in the EA.
* The nonce is 16 random bytes, single use, `auth.nonce_ttl_ms` (default 5 s).
* The MAC is compared in constant time; failures are counted and logged as
  `auth_failed` with a reason (`nonce_mismatch`, `nonce_expired`, `bad_mac`).
* The client may retry up to `auth.max_auth_attempts` (default 3), each attempt
  with a fresh nonce.

## Messages

Client → bridge:

| `msg_type` | Purpose | Notes |
|---|---|---|
| `hello` | identify the gateway | `schema_version` must equal 1 |
| `auth` | prove possession of the secret | single-use nonce |
| `symbol_spec` | broker contract specification | replaces config reference values |
| `quote` | bid/ask/last + broker timestamp | fire-and-forget, no per-tick ack |
| `book_snapshot` | depth levels with an explicit status | never sent as an empty book |
| `book_unavailable` | "this broker publishes no depth" | first-class state |
| `heartbeat` | liveness + EA counters | server replies `ping` + `ack` |
| `execution_report` | outcome of a submitted order | recorded; Phase 1 has no submitter |
| `bye` | courtesy close | |

Bridge → EA:

| `msg_type` | Purpose |
|---|---|
| `challenge` | nonce for the handshake |
| `auth_ok` / `auth_failed` | handshake result |
| `ack` | per-message status (`ok`, `rejected`, `duplicate`) with detail |
| `ping` | heartbeat reply carrying server time |
| `protocol_error` | fatal protocol problem (`code`, `message`) |
| `execution_request` | approved order to submit (Phase 6 only) |
| `bye` | server-initiated close |

Example quote:

```json
{"msg_type":"quote","schema_version":1,"symbol":"EURUSD",
 "bid":1.08500,"ask":1.08502,"tick_volume":3,
 "source_time_ns":1795787080245944871}
```

Prices are JSON numbers in the EA's encoding and are parsed with
`rust_decimal::from_str_exact`, then converted to integer ticks. They are never
routed through a binary float.

Example depth snapshot:

```json
{"msg_type":"book_snapshot","schema_version":1,"snapshot":{
  "symbol":"XAUUSD","status":"AVAILABLE","snapshot_id":7,
  "source_time_ns":1795787080245944871,
  "levels":[{"side":0,"level":0,"price":2043.17,"quantity":4.0},
            {"side":1,"level":0,"price":2043.31,"quantity":3.0}]}}
```

Book status values: `AVAILABLE`, `UNAVAILABLE`, `STALE`, `INCOMPLETE`,
`RECOVERING`. Unknown status strings are rejected, not coerced.

## Sequence numbers

`seq` is optional (not every feed supplies one). When present it is tracked per
`(symbol, stream)` with a bounded reordering window:

| Verdict | Meaning | Effect |
|---|---|---|
| `First` | first number on this stream | accepted |
| `Ok` | expected next number | accepted |
| `Gap` | numbers skipped | accepted + `SEQUENCE_GAP` flag + warning |
| `OutOfOrder` | arrived after a higher number | accepted + `OUT_OF_ORDER` flag |
| `Duplicate` | number already seen | recorded, **not** accepted, not published |
| `NoSequence` | feed supplies none | accepted + informational flag |

Book snapshots carry `snapshot_id` and no `seq` (as the EA does), so the quote
stream owns the sequence counter.

## Quality flags

`STALE_SOURCE`, `CLOCK_SKEW`, `EXCESSIVE_SPREAD`, `SEQUENCE_GAP`,
`OUT_OF_ORDER`, `DUPLICATE_SEQUENCE`, `NO_SEQUENCE`, `BOOK_UNAVAILABLE`,
`BOOK_STALE`, `LATE_ARRIVAL`, `UNKNOWN_SYMBOL`.

All are blocking except `NO_SEQUENCE`, `BOOK_UNAVAILABLE` and `BOOK_STALE`:
missing depth reduces capability (and is visible in the dashboard) but does not
invalidate a quote.

## Failure semantics

* Malformed frame → `protocol_error` (code 400) and close.
* Unsupported `schema_version` → `protocol_error` (code 426) and close.
* Unknown symbol in a quote → logged, message dropped; the symbol is not guessed.
* Sub-tick or crossed quote → rejected before it reaches the pipeline.
* Idle connection beyond `wire.idle_timeout_ms` → closed, counted in health.
