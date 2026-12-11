CREATE TABLE IF NOT EXISTS us_stocks_position_snapshots (
    strategy_name text NOT NULL,
    bar_end_us bigint NOT NULL,
    published_us bigint NOT NULL,
    snapshot jsonb NOT NULL,
    stored_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (strategy_name, bar_end_us),
    CHECK (bar_end_us % 60000000 = 0)
);

CREATE INDEX IF NOT EXISTS us_stocks_position_snapshots_publication_idx
    ON us_stocks_position_snapshots (strategy_name, published_us);

-- Closed, unadjusted US equity bars from the minute Kline provider.
CREATE TABLE IF NOT EXISTS us_stocks_minute_klines (
    instrument text NOT NULL,
    bar_end_us bigint NOT NULL,
    open_price double precision NOT NULL,
    high_price double precision NOT NULL,
    low_price double precision NOT NULL,
    close_price double precision NOT NULL,
    volume_shares bigint,
    PRIMARY KEY (instrument, bar_end_us),
    CHECK (bar_end_us > 0 AND bar_end_us % 60000000 = 0),
    CHECK (low_price > 0 AND high_price < 'Infinity'::double precision),
    CHECK (low_price <= LEAST(open_price, close_price)
        AND high_price >= GREATEST(open_price, close_price)),
    CHECK (volume_shares >= 0)
);

ALTER TABLE us_stocks_minute_klines
    ADD COLUMN IF NOT EXISTS volume_ib double precision;

CREATE TABLE IF NOT EXISTS us_stocks_kline_offsets (
    topic text NOT NULL,
    partition integer NOT NULL,
    next_offset bigint NOT NULL CHECK (next_offset >= 0),
    PRIMARY KEY (topic, partition)
);
