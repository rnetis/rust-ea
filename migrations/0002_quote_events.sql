-- 0002 · quote events (query store)
--
-- The append-only JSONL recording remains the authority for raw events; this
-- table is the query-oriented projection used by the dashboard and research.
-- TimescaleDB is optional: if the extension is not installed the tables are
-- ordinary PostgreSQL tables and everything still works (slower).

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'timescaledb') THEN
        CREATE EXTENSION IF NOT EXISTS timescaledb;
    END IF;
END;
$$;

CREATE TABLE IF NOT EXISTS quote_events (
    event_time TIMESTAMPTZ NOT NULL,
    receive_time TIMESTAMPTZ NOT NULL,
    instrument_id BIGINT NOT NULL REFERENCES instruments(id),
    event_id BIGINT NOT NULL,
    sequence_id BIGINT,
    bid NUMERIC(24,12) NOT NULL,
    ask NUMERIC(24,12) NOT NULL,
    last_price NUMERIC(24,12),
    bid_volume NUMERIC(24,8),
    ask_volume NUMERIC(24,8),
    tick_volume NUMERIC(24,8),
    source_id TEXT NOT NULL,
    PRIMARY KEY (event_time, event_id)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
        PERFORM create_hypertable('quote_events', 'event_time', if_not_exists => TRUE);
    END IF;
END;
$$;

CREATE INDEX IF NOT EXISTS quote_events_instrument_time_idx
    ON quote_events (instrument_id, event_time DESC);

COMMENT ON TABLE quote_events IS
    'Top-of-book quotes. bid/ask are tick counts scaled by instruments.tick_size (see docs).';
