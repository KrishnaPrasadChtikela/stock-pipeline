-- ─────────────────────────────────────────────────────────────
--  PostgreSQL initialisation — runs automatically on first start
--  Schema stores OHLCV (Open/High/Low/Close/Volume) candle bars
-- ─────────────────────────────────────────────────────────────

-- ── Raw 1-minute OHLCV bars from the Kafka producer ───────────
CREATE TABLE IF NOT EXISTS stock_prices_raw (
    id          SERIAL PRIMARY KEY,
    symbol      VARCHAR(10)    NOT NULL,
    open        NUMERIC(12, 4) NOT NULL,
    high        NUMERIC(12, 4) NOT NULL,
    low         NUMERIC(12, 4) NOT NULL,
    close       NUMERIC(12, 4) NOT NULL,
    volume      BIGINT         NOT NULL DEFAULT 0,
    bar_time    TIMESTAMPTZ    NOT NULL,   -- timestamp of the 1-min candle
    ingested_at TIMESTAMPTZ    DEFAULT NOW(),
    UNIQUE (symbol, bar_time)              -- prevents duplicate bars
);

-- ── Enriched bars written by PySpark ──────────────────────────
--   Adds moving averages, VWAP, and an anomaly flag
CREATE TABLE IF NOT EXISTS stock_prices_processed (
    id              SERIAL PRIMARY KEY,
    symbol          VARCHAR(10)    NOT NULL,
    open            NUMERIC(12, 4) NOT NULL,
    high            NUMERIC(12, 4) NOT NULL,
    low             NUMERIC(12, 4) NOT NULL,
    close           NUMERIC(12, 4) NOT NULL,
    volume          BIGINT         NOT NULL DEFAULT 0,
    bar_time        TIMESTAMPTZ    NOT NULL,
    -- Spark-computed fields
    ema_5           NUMERIC(12, 4),   -- 5-period exponential moving avg
    ema_20          NUMERIC(12, 4),   -- 20-period exponential moving avg
    vwap            NUMERIC(12, 4),   -- volume-weighted avg price (intraday)
    price_change_pct NUMERIC(8, 4),   -- % change from previous bar close
    is_anomaly      BOOLEAN        DEFAULT FALSE,  -- price spike detection
    processed_at    TIMESTAMPTZ    DEFAULT NOW(),
    UNIQUE (symbol, bar_time)
);

-- ── Fast look-up indexes (dashboard queries filter by symbol + time) ─
CREATE INDEX IF NOT EXISTS idx_raw_symbol_time
    ON stock_prices_raw (symbol, bar_time DESC);

CREATE INDEX IF NOT EXISTS idx_processed_symbol_time
    ON stock_prices_processed (symbol, bar_time DESC);
