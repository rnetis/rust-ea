-- 0004 · features and regimes
--
-- Feature versions are immutable: a new calculation creates a new version rather
-- than rewriting history. The primary key includes the version so that two
-- generations of the same feature can coexist and be compared.

CREATE TABLE IF NOT EXISTS feature_observations (
    event_time TIMESTAMPTZ NOT NULL,
    instrument_id BIGINT NOT NULL,
    feature_version TEXT NOT NULL,
    sampling_interval_ms INTEGER NOT NULL,
    mid_price NUMERIC(24,12),
    spread NUMERIC(24,12),
    log_return DOUBLE PRECISION,
    realized_volatility DOUBLE PRECISION,
    order_flow_imbalance DOUBLE PRECISION,
    book_imbalance DOUBLE PRECISION,
    microprice_displacement DOUBLE PRECISION,
    trade_intensity DOUBLE PRECISION,
    depth_depletion DOUBLE PRECISION,
    sample_entropy DOUBLE PRECISION,
    permutation_entropy DOUBLE PRECISION,
    hurst_exponent DOUBLE PRECISION,
    lyapunov_exponent DOUBLE PRECISION,
    quality_score DOUBLE PRECISION,
    validity BOOLEAN NOT NULL,
    PRIMARY KEY (event_time, instrument_id, feature_version, sampling_interval_ms)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
        PERFORM create_hypertable('feature_observations', 'event_time', if_not_exists => TRUE);
    END IF;
END;
$$;

CREATE INDEX IF NOT EXISTS feature_observations_instrument_time_idx
    ON feature_observations (instrument_id, event_time DESC);

CREATE TABLE IF NOT EXISTS market_regimes (
    event_time TIMESTAMPTZ NOT NULL,
    instrument_id BIGINT NOT NULL,
    model_version TEXT NOT NULL,
    bullish_probability DOUBLE PRECISION,
    bearish_probability DOUBLE PRECISION,
    sideways_probability DOUBLE PRECISION,
    volatility_expansion_probability DOUBLE PRECISION,
    volatility_contraction_probability DOUBLE PRECISION,
    liquidity_stress_probability DOUBLE PRECISION,
    transition_probability DOUBLE PRECISION,
    selected_regime TEXT,
    confidence DOUBLE PRECISION,
    PRIMARY KEY (event_time, instrument_id, model_version)
);

CREATE INDEX IF NOT EXISTS market_regimes_instrument_time_idx
    ON market_regimes (instrument_id, event_time DESC);

COMMENT ON TABLE feature_observations IS
    'Immutable, versioned feature vectors. A new calculation must insert a new feature_version.';
COMMENT ON TABLE market_regimes IS
    'Full regime probability distribution; selected_regime is a convenience label only.';
