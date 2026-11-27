-- 0003 · market depth
--
-- MT5 market depth is broker-dependent. `orderbook_events` holds only what the
-- broker actually published; `book_availability_events` records the explicit
-- transitions (AVAILABLE / UNAVAILABLE / STALE / INCOMPLETE / RECOVERING) so a
-- reconstructed book can never be mistaken for fabricated liquidity.

CREATE TABLE IF NOT EXISTS orderbook_events (
    event_time TIMESTAMPTZ NOT NULL,
    instrument_id BIGINT NOT NULL,
    source_id TEXT NOT NULL,
    sequence_id BIGINT,
    snapshot_id BIGINT,
    side SMALLINT NOT NULL,
    level SMALLINT NOT NULL,
    price NUMERIC(24,12) NOT NULL,
    quantity NUMERIC(24,8) NOT NULL,
    update_type SMALLINT NOT NULL,
    PRIMARY KEY (event_time, instrument_id, source_id, side, level)
);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
        PERFORM create_hypertable('orderbook_events', 'event_time', if_not_exists => TRUE);
    END IF;
END;
$$;

CREATE INDEX IF NOT EXISTS orderbook_events_instrument_time_idx
    ON orderbook_events (instrument_id, event_time DESC);

CREATE TABLE IF NOT EXISTS book_availability_events (
    event_time TIMESTAMPTZ NOT NULL,
    instrument_id BIGINT NOT NULL REFERENCES instruments(id),
    source_id TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT,
    PRIMARY KEY (event_time, instrument_id)
);

CREATE INDEX IF NOT EXISTS book_availability_events_instrument_time_idx
    ON book_availability_events (instrument_id, event_time DESC);

COMMENT ON COLUMN orderbook_events.update_type IS
    '0 = snapshot level, 1 = inserted, 2 = updated, 3 = deleted.';
COMMENT ON TABLE book_availability_events IS
    'Explicit depth availability transitions; UNAVAILABLE is a recorded fact, not an empty book.';
