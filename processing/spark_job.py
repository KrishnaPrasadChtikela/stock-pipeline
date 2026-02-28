"""
╔══════════════════════════════════════════════════════════════════╗
║  STEP 3 — PySpark Structured Streaming Job  (production-correct) ║
║                                                                  ║
║  DATA FLOW                                                       ║
║  ─────────────────────────────────────────────────────────────  ║
║  Kafka (stock-prices-raw)                                        ║
║      │  JSON micro-batches every 30 s                            ║
║      ▼                                                           ║
║  [foreachBatch]                                                  ║
║      │                                                           ║
║      ├─► 1. UPSERT raw bars → stock_prices_raw                   ║
║      │                                                           ║
║      └─► 2. For each symbol:                                     ║
║              a. Pull last 50 bars from stock_prices_raw          ║
║                 (gives EMA its required history)                 ║
║              b. Append new bars from this batch                  ║
║              c. Compute indicators in pandas:                    ║
║                   EMA-5, EMA-20, VWAP (daily), price_change_pct ║
║                   is_anomaly                                     ║
║              d. UPSERT enriched rows → stock_prices_processed   ║
║                                                                  ║
║  WHY "PULL HISTORY FROM POSTGRES"?                               ║
║  ─────────────────────────────────────────────────────────────  ║
║  EMA is a stateful calculation — each value depends on the       ║
║  previous one.  A micro-batch only has 1-3 new bars.  If we      ║
║  compute EMA on just those bars we get a useless number.         ║
║                                                                  ║
║  The pattern of "merge streaming data with stored history" is    ║
║  the standard way to handle stateful enrichment in real          ║
║  big-data pipelines (Lambda / Kappa architectures).              ║
║                                                                  ║
║  PYSPARK CONCEPTS USED                                           ║
║  ─────────────────────────────────────────────────────────────  ║
║  • SparkSession          — single entry-point for all Spark ops  ║
║  • readStream            — create a streaming DataFrame          ║
║  • from_json / schema    — parse Kafka's raw bytes into columns  ║
║  • withWatermark         — handle late-arriving data             ║
║  • writeStream.foreachBatch — run Python code per micro-batch    ║
║  • trigger(processingTime)  — how often Spark wakes up to process║
║  • checkpointLocation    — fault-tolerance: resume after crash   ║
║  • toPandas()            — convert Spark DF → pandas for maths  ║
╚══════════════════════════════════════════════════════════════════╝

Quick-start:
    # Option A — local (requires Java 11+ and spark-submit on PATH)
    bash processing/spark_submit.sh local

    # Option B — inside Docker Spark container
    bash processing/spark_submit.sh docker
"""

from __future__ import annotations

import os
import logging
from datetime import date
from typing import Optional

import pandas as pd
import numpy as np
import psycopg2
import psycopg2.extras
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, LongType,
)

# ──────────────────────────────────────────────────────────────────
#  CONFIGURATION  (override with environment variables in Docker)
# ──────────────────────────────────────────────────────────────────
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS",   "localhost:9092")
KAFKA_TOPIC   = os.getenv("KAFKA_TOPIC",     "stock-prices-raw")

PG_HOST = os.getenv("POSTGRES_HOST",     "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("POSTGRES_DB",       "stockdb")
PG_USER = os.getenv("POSTGRES_USER",     "admin")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "admin123")

# How many historical bars to fetch from PostgreSQL when computing EMA.
# EMA-20 needs at least 20 bars to warm up; MACD needs 26.
# 60 bars gives comfortable warm-up headroom.
HISTORY_BARS = 60

# A price change of more than this % in a single 1-min bar is flagged anomaly
ANOMALY_THRESHOLD_PCT = 3.0

# ──────────────────────────────────────────────────────────────────
#  LOGGING
# ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
)
log = logging.getLogger("spark_job")

# ──────────────────────────────────────────────────────────────────
#  KAFKA MESSAGE SCHEMA
#  Must match the fields published by ingestion/producer.py
# ──────────────────────────────────────────────────────────────────
MESSAGE_SCHEMA = StructType([
    StructField("symbol",     StringType(), False),
    StructField("open",       DoubleType(), False),
    StructField("high",       DoubleType(), False),
    StructField("low",        DoubleType(), False),
    StructField("close",      DoubleType(), False),
    StructField("volume",     LongType(),   False),
    StructField("bar_time",   StringType(), False),   # ISO-8601
    StructField("event_time", StringType(), False),
])


# ══════════════════════════════════════════════════════════════════
#  SECTION 1 — SPARK SESSION
# ══════════════════════════════════════════════════════════════════

def create_spark() -> SparkSession:
    """
    Build and return the SparkSession.

    spark.jars.packages tells Spark to download two Maven artifacts:
      1. spark-sql-kafka  — lets Spark read/write Kafka topics
      2. postgresql       — JDBC driver for PostgreSQL

    On the first run Spark downloads ~30 MB and caches them in
    ~/.ivy2/cache.  Subsequent runs load from cache instantly.
    """
    return (
        SparkSession.builder
        .appName("StockPipeline-Streaming")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
            "org.postgresql:postgresql:42.7.3",
        )
        # 4 shuffle partitions is efficient for a single-machine setup
        .config("spark.sql.shuffle.partitions", "4")
        # Only show WARN-level logs from Spark internals (they're noisy)
        .config("spark.driver.extraJavaOptions", "-Dlog4j.rootCategory=WARN,console")
        .getOrCreate()
    )


# ══════════════════════════════════════════════════════════════════
#  SECTION 2 — KAFKA STREAM READER
# ══════════════════════════════════════════════════════════════════

def read_stream(spark: SparkSession) -> DataFrame:
    """
    Connect to Kafka and return a *streaming* DataFrame.

    Each row in the DataFrame represents one Kafka message.
    The stream is lazy — nothing is read until a query starts.

    Key options:
      startingOffsets='latest'  — only process NEW messages;
                                  set to 'earliest' to replay all
      failOnDataLoss=false      — keep running if Kafka loses data
                                  (happens when a topic is deleted)
    """
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Kafka delivers:  key (bytes), value (bytes), timestamp, partition, offset
    # We care about 'value' (our JSON) and the Kafka-assigned timestamp.
    parsed = (
        raw
        .select(
            F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("d"),
            F.col("timestamp").alias("kafka_ts"),
        )
        .select("d.*", "kafka_ts")
        .withColumn("bar_time", F.to_timestamp("bar_time"))
        # Watermark: tells Spark "data won't arrive more than 2 min late".
        # Spark uses this to garbage-collect state and emit final results.
        .withWatermark("bar_time", "2 minutes")
    )

    return parsed


# ══════════════════════════════════════════════════════════════════
#  SECTION 3 — POSTGRESQL HELPERS  (psycopg2, runs inside foreachBatch)
# ══════════════════════════════════════════════════════════════════

def pg_connect():
    """Open and return a psycopg2 connection."""
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        dbname=PG_DB, user=PG_USER, password=PG_PASS,
    )


def fetch_history(symbol: str, limit: int = HISTORY_BARS) -> pd.DataFrame:
    """
    Pull the most recent `limit` bars for a symbol from stock_prices_raw.

    This is the crucial piece that gives EMA its historical context.
    Without this, EMA computed on a 2-bar micro-batch would be meaningless.

    Returns a pandas DataFrame with columns:
        bar_time, open, high, low, close, volume
    Sorted oldest-first (required for EMA to compute in order).
    """
    sql = """
        SELECT bar_time, open, high, low, close, volume
        FROM   stock_prices_raw
        WHERE  symbol = %s
        ORDER  BY bar_time DESC
        LIMIT  %s
    """
    conn = pg_connect()
    try:
        df = pd.read_sql(sql, conn, params=(symbol, limit))
        df["bar_time"] = pd.to_datetime(df["bar_time"], utc=True)
        return df.sort_values("bar_time").reset_index(drop=True)
    finally:
        conn.close()


def upsert_raw(rows: list[dict]) -> None:
    """
    Insert raw OHLCV bars into stock_prices_raw.

    ON CONFLICT (symbol, bar_time) DO NOTHING means:
      If this bar was already inserted (e.g. Spark retried the batch),
      silently skip it.  The UNIQUE constraint on (symbol, bar_time)
      in the table definition makes this safe.

    This is called 'idempotent write' — running it multiple times
    produces the same result as running it once.
    """
    if not rows:
        return

    sql = """
        INSERT INTO stock_prices_raw
            (symbol, open, high, low, close, volume, bar_time)
        VALUES
            (%(symbol)s, %(open)s, %(high)s, %(low)s, %(close)s,
             %(volume)s, %(bar_time)s)
        ON CONFLICT (symbol, bar_time) DO NOTHING
    """
    conn = pg_connect()
    try:
        with conn:
            psycopg2.extras.execute_batch(conn.cursor(), sql, rows, page_size=100)
        log.info("  upsert_raw: %d rows → stock_prices_raw", len(rows))
    finally:
        conn.close()


def upsert_processed(rows: list[dict]) -> None:
    """
    Insert enriched bars into stock_prices_processed.

    ON CONFLICT DO UPDATE: if the bar already exists (Spark retry),
    update the computed fields in case the enrichment improved
    (e.g. the next batch brought more history for a warmer EMA).
    """
    if not rows:
        return

    sql = """
        INSERT INTO stock_prices_processed
            (symbol, open, high, low, close, volume, bar_time,
             ema_5, ema_20, vwap, price_change_pct, is_anomaly)
        VALUES
            (%(symbol)s, %(open)s, %(high)s, %(low)s, %(close)s,
             %(volume)s, %(bar_time)s,
             %(ema_5)s, %(ema_20)s, %(vwap)s,
             %(price_change_pct)s, %(is_anomaly)s)
        ON CONFLICT (symbol, bar_time) DO UPDATE SET
            ema_5            = EXCLUDED.ema_5,
            ema_20           = EXCLUDED.ema_20,
            vwap             = EXCLUDED.vwap,
            price_change_pct = EXCLUDED.price_change_pct,
            is_anomaly       = EXCLUDED.is_anomaly,
            processed_at     = NOW()
    """
    conn = pg_connect()
    try:
        with conn:
            psycopg2.extras.execute_batch(conn.cursor(), sql, rows, page_size=100)
        log.info("  upsert_processed: %d rows → stock_prices_processed", len(rows))
    finally:
        conn.close()


# ══════════════════════════════════════════════════════════════════
#  SECTION 4 — PANDAS INDICATOR MATHS
# ══════════════════════════════════════════════════════════════════

def compute_ema(series: pd.Series, span: int) -> pd.Series:
    """
    Exponential Moving Average using Wilder's smoothing factor.

    The EWM formula:   EMA_t = close_t * α  +  EMA_(t-1) * (1 - α)
    where α = 2 / (span + 1)

    adjust=False means we use the recursive formula above, which
    matches what trading platforms like TradingView compute.
    """
    return series.ewm(span=span, adjust=False).mean()


def compute_vwap(df: pd.DataFrame) -> pd.Series:
    """
    Volume-Weighted Average Price (VWAP), reset each calendar day.

    Formula:   VWAP = Σ(typical_price × volume) / Σ(volume)
    typical_price = (high + low + close) / 3

    VWAP resets at market open each day, so we group by date first.
    Institutional traders use VWAP as a benchmark — price above VWAP
    is considered bullish intraday sentiment, below is bearish.
    """
    df = df.copy()
    df["_date"]    = df["bar_time"].dt.date
    df["_typical"] = (df["high"] + df["low"] + df["close"]) / 3
    df["_tpv"]     = df["_typical"] * df["volume"]

    # Cumulative sums per day, preserving original index
    df["_cum_tpv"] = df.groupby("_date")["_tpv"].cumsum()
    df["_cum_vol"] = df.groupby("_date")["volume"].cumsum()

    vwap = df["_cum_tpv"] / df["_cum_vol"]
    vwap = vwap.fillna(df["close"])  # fallback if volume is 0
    return vwap


def enrich_symbol(combined: pd.DataFrame) -> pd.DataFrame:
    """
    Compute all technical indicators for a single symbol's bars.

    `combined` = historical bars (from PostgreSQL) + new bars (from Kafka batch).
    All bars are sorted oldest-first so the rolling/ewm operations
    compute correctly.

    Returns the same DataFrame with extra columns added.
    """
    df = combined.copy().sort_values("bar_time").reset_index(drop=True)
    close = df["close"]

    # ── Moving averages ────────────────────────────────────────
    df["ema_5"]  = compute_ema(close, span=5)
    df["ema_20"] = compute_ema(close, span=20)

    # ── VWAP (intraday, resets each day) ──────────────────────
    df["vwap"] = compute_vwap(df)

    # ── Price change % vs previous bar ────────────────────────
    df["price_change_pct"] = close.pct_change() * 100

    # ── Anomaly flag ──────────────────────────────────────────
    df["is_anomaly"] = df["price_change_pct"].abs() > ANOMALY_THRESHOLD_PCT

    # Replace NaN (first bar has no pct_change) with 0
    df["price_change_pct"] = df["price_change_pct"].fillna(0.0)
    df["is_anomaly"]        = df["is_anomaly"].fillna(False)

    return df


# ══════════════════════════════════════════════════════════════════
#  SECTION 5 — foreachBatch HANDLER
# ══════════════════════════════════════════════════════════════════

def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    """
    Called by Spark once per micro-batch (every 30 seconds by default).

    `batch_df` is a STATIC DataFrame — it behaves like a normal
    (non-streaming) Spark DataFrame, so we can call .count(), .toPandas(),
    .filter(), etc. on it freely.

    Pipeline for each batch:
      1. Convert to pandas
      2. UPSERT raw bars → stock_prices_raw
      3. For each symbol:
           a. Fetch history from stock_prices_raw (for EMA warmup)
           b. Merge history + new bars
           c. Compute EMA, VWAP, anomaly in pandas
           d. UPSERT enriched new bars → stock_prices_processed
    """
    if batch_df.isEmpty():
        log.info("Batch %d: empty, skipping.", batch_id)
        return

    # ── Step 1: Convert to pandas ──────────────────────────────
    # toPandas() collects all rows from the Spark cluster to the
    # driver (this machine).  Fine for 1-min bars — the volume is tiny.
    pdf = batch_df.toPandas()
    pdf["bar_time"] = pd.to_datetime(pdf["bar_time"], utc=True)

    log.info(
        "Batch %d: received %d rows for symbols: %s",
        batch_id, len(pdf), sorted(pdf["symbol"].unique()),
    )

    # ── Step 2: Write raw bars ─────────────────────────────────
    raw_rows = pdf[["symbol", "open", "high", "low", "close", "volume", "bar_time"]].copy()
    raw_rows["bar_time"] = raw_rows["bar_time"].dt.strftime("%Y-%m-%d %H:%M:%S%z")
    upsert_raw(raw_rows.to_dict("records"))

    # ── Step 3: Enrich per symbol ──────────────────────────────
    all_enriched: list[dict] = []

    for symbol, new_bars in pdf.groupby("symbol"):
        new_bars = new_bars.sort_values("bar_time").reset_index(drop=True)

        # a. Pull historical bars from PostgreSQL so EMA has context
        history = fetch_history(symbol, limit=HISTORY_BARS)
        log.info("  %s: %d new bars + %d history bars", symbol, len(new_bars), len(history))

        # b. Combine — history first, then new bars
        #    drop_duplicates prevents double-counting if a bar already
        #    exists in both history and the current batch
        combined = (
            pd.concat([history, new_bars], ignore_index=True)
            .drop_duplicates(subset=["bar_time"])
            .sort_values("bar_time")
            .reset_index(drop=True)
        )

        # c. Compute all indicators on the full combined series
        enriched = enrich_symbol(combined)

        # d. Keep only the NEW bars (the ones from this batch)
        #    We don't re-write historical bars that already exist.
        new_bar_times = set(new_bars["bar_time"])
        to_write = enriched[enriched["bar_time"].isin(new_bar_times)].copy()

        # Tag with symbol and format bar_time for PostgreSQL
        to_write["symbol"]   = symbol
        to_write["bar_time"] = to_write["bar_time"].dt.strftime("%Y-%m-%d %H:%M:%S%z")

        # Round floats to 4 decimal places
        for col in ["ema_5", "ema_20", "vwap", "price_change_pct", "open", "high", "low", "close"]:
            to_write[col] = to_write[col].round(4)

        all_enriched.extend(
            to_write[[
                "symbol", "open", "high", "low", "close", "volume",
                "bar_time", "ema_5", "ema_20", "vwap", "price_change_pct", "is_anomaly",
            ]].to_dict("records")
        )

    # ── Step 4: Write enriched bars to processed table ─────────
    upsert_processed(all_enriched)

    log.info("Batch %d: complete. %d enriched rows written.", batch_id, len(all_enriched))


# ══════════════════════════════════════════════════════════════════
#  SECTION 6 — MAIN
# ══════════════════════════════════════════════════════════════════

def main() -> None:
    """
    Entry point:
      1. Create SparkSession
      2. Build the streaming read from Kafka
      3. Attach foreachBatch handler
      4. Start the streaming query
      5. Block until Ctrl+C or failure
    """
    log.info("Starting Spark streaming job ...")
    log.info("  Kafka:      %s  topic=%s", KAFKA_BROKERS, KAFKA_TOPIC)
    log.info("  PostgreSQL: %s:%s/%s", PG_HOST, PG_PORT, PG_DB)

    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    stream_df = read_stream(spark)

    query = (
        stream_df.writeStream
        .foreachBatch(process_batch)
        # Wake up every 30 seconds to process whatever has arrived in Kafka
        .trigger(processingTime="30 seconds")
        # Checkpoint: if the job crashes, Spark reads from here to know
        # which Kafka offsets were already processed (avoids re-processing)
        .option("checkpointLocation", "/tmp/spark-checkpoint/stock-pipeline")
        .start()
    )

    log.info("Streaming query started (batch every 30 s).")
    log.info("  Spark UI:  http://localhost:4040  (streaming stats)")
    log.info("  Press Ctrl+C to stop cleanly.\n")

    try:
        # Block the main thread until the query stops or raises an exception
        query.awaitTermination()
    except KeyboardInterrupt:
        log.info("Ctrl+C received — stopping query ...")
        query.stop()
        log.info("Query stopped.")


if __name__ == "__main__":
    main()
