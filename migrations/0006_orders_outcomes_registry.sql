-- 0006 · orders, executions, outcomes and the model registry

CREATE TABLE IF NOT EXISTS orders (
    id UUID PRIMARY KEY,
    proposal_id UUID NOT NULL REFERENCES trade_proposals(id),
    mt5_order_ticket BIGINT,
    mt5_position_ticket BIGINT,
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL,
    order_type TEXT NOT NULL,
    requested_price NUMERIC(24,12),
    executed_price NUMERIC(24,12),
    requested_volume NUMERIC(20,8),
    filled_volume NUMERIC(20,8),
    commission NUMERIC(20,8),
    slippage NUMERIC(20,12),
    status TEXT NOT NULL,
    submitted_at TIMESTAMPTZ,
    acknowledged_at TIMESTAMPTZ,
    filled_at TIMESTAMPTZ,
    rejection_reason TEXT,
    idempotency_key TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Idempotency: the same key must never produce a second order row.
CREATE UNIQUE INDEX IF NOT EXISTS orders_idempotency_key
    ON orders (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS orders_proposal_idx ON orders (proposal_id);
CREATE INDEX IF NOT EXISTS orders_status_idx ON orders (status, created_at DESC);

CREATE TABLE IF NOT EXISTS trade_outcomes (
    id UUID PRIMARY KEY,
    order_id UUID REFERENCES orders(id),
    outcome TEXT NOT NULL,
    net_profit NUMERIC(20,8),
    maximum_favorable_excursion NUMERIC(24,12),
    maximum_adverse_excursion NUMERIC(24,12),
    holding_duration_ms BIGINT,
    stop_triggered BOOLEAN,
    target_triggered BOOLEAN,
    recorded_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS trade_outcomes_order_idx ON trade_outcomes (order_id);

CREATE TABLE IF NOT EXISTS model_registry (
    id UUID PRIMARY KEY,
    model_name TEXT NOT NULL,
    model_version TEXT NOT NULL,
    artifact_path TEXT NOT NULL,
    training_start TIMESTAMPTZ,
    training_end TIMESTAMPTZ,
    validation_start TIMESTAMPTZ,
    validation_end TIMESTAMPTZ,
    feature_version TEXT NOT NULL,
    metrics JSONB,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(model_name, model_version)
);

CREATE INDEX IF NOT EXISTS model_registry_status_idx ON model_registry (status, created_at DESC);

CREATE TABLE IF NOT EXISTS model_drift_observations (
    event_time TIMESTAMPTZ NOT NULL,
    model_name TEXT NOT NULL,
    model_version TEXT NOT NULL,
    drift_score DOUBLE PRECISION,
    calibration_error DOUBLE PRECISION,
    observation_only BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (event_time, model_name, model_version)
);

COMMENT ON TABLE model_registry IS
    'Immutable model governance record: version, data ranges, feature version, metrics, approval status.';
COMMENT ON COLUMN model_drift_observations.observation_only IS
    'True when degradation forced observation-only mode; model replacement is always manual.';
