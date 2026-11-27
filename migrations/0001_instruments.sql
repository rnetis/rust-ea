-- 0001 · instruments and broker contract specifications
--
-- Contract specifications are *broker data*, not constants. Every refresh is
-- versioned in `instrument_spec_history` so that a historical fill can always be
-- re-priced with the specification that was in force at the time.

CREATE TABLE IF NOT EXISTS instruments (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT UNIQUE NOT NULL,
    description TEXT,
    digits SMALLINT NOT NULL,
    point_size NUMERIC(20,10) NOT NULL,
    tick_size NUMERIC(20,10) NOT NULL,
    contract_size NUMERIC(24,8),
    tick_value NUMERIC(24,8),
    min_volume NUMERIC(20,8),
    max_volume NUMERIC(20,8),
    volume_step NUMERIC(20,8),
    account_currency TEXT,
    enabled BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Append-only history of every specification the broker reported.
CREATE TABLE IF NOT EXISTS instrument_spec_history (
    id BIGSERIAL PRIMARY KEY,
    instrument_id BIGINT NOT NULL REFERENCES instruments(id),
    captured_at TIMESTAMPTZ NOT NULL,
    digits SMALLINT NOT NULL,
    point_size NUMERIC(20,10) NOT NULL,
    tick_size NUMERIC(20,10) NOT NULL,
    contract_size NUMERIC(24,8),
    tick_value NUMERIC(24,8),
    min_volume NUMERIC(20,8),
    max_volume NUMERIC(20,8),
    volume_step NUMERIC(20,8),
    account_currency TEXT,
    depth_available BOOLEAN NOT NULL DEFAULT FALSE,
    broker TEXT,
    source_fingerprint TEXT,
    PRIMARY KEY (id, captured_at)
);

CREATE INDEX IF NOT EXISTS instrument_spec_history_instrument_idx
    ON instrument_spec_history (instrument_id, captured_at DESC);

COMMENT ON TABLE instruments IS
    'Current contract specification per symbol, as reported by the broker (MT5 SymbolInfo*).';
COMMENT ON TABLE instrument_spec_history IS
    'Append-only history of broker contract specifications; never updated in place.';
