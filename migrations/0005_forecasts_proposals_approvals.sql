-- 0005 · forecasts, proposals and approvals

CREATE TABLE IF NOT EXISTS forecasts (
    id UUID PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    instrument_id BIGINT NOT NULL,
    horizon_seconds INTEGER NOT NULL,
    model_version TEXT NOT NULL,
    feature_version TEXT NOT NULL,
    probability_up DOUBLE PRECISION,
    probability_down DOUBLE PRECISION,
    probability_neutral DOUBLE PRECISION,
    expected_return DOUBLE PRECISION,
    predicted_volatility DOUBLE PRECISION,
    quantile_05 DOUBLE PRECISION,
    quantile_25 DOUBLE PRECISION,
    quantile_50 DOUBLE PRECISION,
    quantile_75 DOUBLE PRECISION,
    quantile_95 DOUBLE PRECISION,
    expected_mfe DOUBLE PRECISION,
    expected_mae DOUBLE PRECISION,
    uncertainty DOUBLE PRECISION,
    calibration_version TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS forecasts_instrument_time_idx
    ON forecasts (instrument_id, event_time DESC);
CREATE INDEX IF NOT EXISTS forecasts_horizon_idx
    ON forecasts (instrument_id, horizon_seconds, event_time DESC);

CREATE TABLE IF NOT EXISTS trade_proposals (
    id UUID PRIMARY KEY,
    instrument_id BIGINT NOT NULL,
    forecast_id UUID REFERENCES forecasts(id),
    direction TEXT NOT NULL,
    entry_type TEXT NOT NULL,
    entry_price NUMERIC(24,12),
    stop_loss NUMERIC(24,12),
    take_profit NUMERIC(24,12),
    volume NUMERIC(20,8),
    risk_amount NUMERIC(20,8),
    risk_percentage DOUBLE PRECISION,
    expected_net_return DOUBLE PRECISION,
    probability_of_success DOUBLE PRECISION,
    expected_reward_risk DOUBLE PRECISION,
    status TEXT NOT NULL,
    reason_codes JSONB,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS trade_proposals_status_idx
    ON trade_proposals (status, expires_at DESC);

-- The approval row is evidence: it binds an operator decision to a proposal hash.
-- There is deliberately no UPDATE path: a decision is never rewritten.
CREATE TABLE IF NOT EXISTS trade_approvals (
    id UUID PRIMARY KEY,
    proposal_id UUID NOT NULL REFERENCES trade_proposals(id),
    action TEXT NOT NULL,
    approved_by TEXT NOT NULL,
    approved_at TIMESTAMPTZ DEFAULT NOW(),
    original_proposal_hash TEXT NOT NULL,
    modified_parameters JSONB
);

CREATE UNIQUE INDEX IF NOT EXISTS trade_approvals_one_approve_per_proposal
    ON trade_approvals (proposal_id)
    WHERE action = 'APPROVE';

COMMENT ON COLUMN trade_approvals.original_proposal_hash IS
    'SHA-256 of the proposal content the operator saw; execution verifies it.';
COMMENT ON INDEX trade_approvals_one_approve_per_proposal IS
    'One approval per proposal: a duplicate approval must not be able to create a second order.';
