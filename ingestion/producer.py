"""
╔══════════════════════════════════════════════════════════════╗
║  STEP 2 — Kafka Producer  (OHLCV 1-minute bars)              ║
║                                                              ║
║  What this script does:                                      ║
║    1. Every 60 seconds fetches all 1-minute candle bars      ║
║       for today from Yahoo Finance (via yfinance)            ║
║    2. Only publishes bars it hasn't sent before              ║
║       (tracks the last bar_time per symbol in memory)        ║
║    3. Each message is a JSON OHLCV candle:                   ║
║       { symbol, open, high, low, close, volume, bar_time }   ║
║    4. Published to Kafka topic "stock-prices-raw"            ║
║                                                              ║
║  Why OHLCV instead of just price?                            ║
║    Candlestick charts, RSI, MACD, and Bollinger Bands all    ║
║    need Open/High/Low/Close/Volume — not just Close.         ║
║                                                              ║
║  Data freshness note:                                        ║
║    yfinance returns bars that are ~1-2 minutes behind        ║
║    real-time (free tier).  Suitable for intraday analysis    ║
║    and manual trading decisions.                             ║
╚══════════════════════════════════════════════════════════════╝

Run:
    pip install -r requirements.txt
    python producer.py
"""

import json
import time
import logging
from datetime import datetime, timezone, date

import yfinance as yf
import pandas as pd
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# ─────────────────────────────────────────────────────────────
#  CONFIGURATION
# ─────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC              = "stock-prices-raw"

# Add/remove any valid US equity ticker
SYMBOLS = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA"]

# How often to ask yfinance for new bars (seconds).
# Must be >= 60 because bars are 1-minute resolution.
POLL_INTERVAL_SECONDS = 60

# ─────────────────────────────────────────────────────────────
#  LOGGING
# ─────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────
#  SERIALIZER  — dict → JSON bytes
# ─────────────────────────────────────────────────────────────
def json_serializer(data: dict) -> bytes:
    return json.dumps(data, default=str).encode("utf-8")


# ─────────────────────────────────────────────────────────────
#  CREATE PRODUCER
# ─────────────────────────────────────────────────────────────
def create_producer() -> KafkaProducer:
    log.info("Connecting to Kafka at %s ...", KAFKA_BOOTSTRAP_SERVERS)
    for attempt in range(1, 6):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=json_serializer,
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                retries=3,
            )
            log.info("Connected to Kafka.")
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka not ready (attempt %d/5). Retrying in 5 s ...", attempt)
            time.sleep(5)
    raise RuntimeError(
        "Cannot connect to Kafka after 5 attempts.\n"
        "Make sure Docker containers are running: docker compose ps"
    )


# ─────────────────────────────────────────────────────────────
#  FETCH 1-MINUTE OHLCV BARS
# ─────────────────────────────────────────────────────────────
def fetch_bars(symbol: str) -> pd.DataFrame:
    """
    Returns a DataFrame of 1-minute OHLCV bars for today.

    yfinance interval options: 1m, 2m, 5m, 15m, 30m, 60m, 1d ...
    period='1d' fetches bars from market open to the current time.

    Columns returned: Open, High, Low, Close, Volume
    Index: DatetimeIndex (the bar timestamps, UTC-aware)
    """
    try:
        ticker = yf.Ticker(symbol)
        df = ticker.history(period="1d", interval="1m")

        if df.empty:
            log.warning("%s: no bars returned (market may be closed)", symbol)
            return pd.DataFrame()

        # Normalise column names to lowercase
        df.columns = [c.lower() for c in df.columns]
        df = df[["open", "high", "low", "close", "volume"]]

        # Ensure the index (bar timestamps) is UTC-aware
        if df.index.tzinfo is None:
            df.index = df.index.tz_localize("UTC")
        else:
            df.index = df.index.tz_convert("UTC")

        return df

    except Exception as exc:
        log.error("Error fetching bars for %s: %s", symbol, exc)
        return pd.DataFrame()


# ─────────────────────────────────────────────────────────────
#  PUBLISH  — send one bar as a Kafka message
# ─────────────────────────────────────────────────────────────
def publish_bar(producer: KafkaProducer, symbol: str, bar_time: pd.Timestamp, row: pd.Series) -> None:
    message = {
        "symbol":    symbol,
        "open":      round(float(row["open"]),   4),
        "high":      round(float(row["high"]),   4),
        "low":       round(float(row["low"]),    4),
        "close":     round(float(row["close"]),  4),
        "volume":    int(row["volume"]),
        # bar_time = when this 1-minute candle started
        "bar_time":  bar_time.isoformat(),
        # event_time = when we published it to Kafka
        "event_time": datetime.now(timezone.utc).isoformat(),
    }

    future = producer.send(KAFKA_TOPIC, key=symbol, value=message)
    future.add_callback(_on_success)
    future.add_errback(_on_error)


def _on_success(meta):
    log.debug("Acked  partition=%d  offset=%d", meta.partition, meta.offset)


def _on_error(exc):
    log.error("Publish failed: %s", exc)


# ─────────────────────────────────────────────────────────────
#  MAIN LOOP
# ─────────────────────────────────────────────────────────────
def run():
    producer = create_producer()

    # Track the last bar_time we sent per symbol so we never re-send
    # a bar that Kafka already has.
    last_sent: dict[str, pd.Timestamp] = {}

    log.info("Producer started.  Symbols: %s", SYMBOLS)
    log.info("Topic: %s   Interval: %ds", KAFKA_TOPIC, POLL_INTERVAL_SECONDS)
    log.info("Watch messages at http://localhost:8080")
    log.info("Press Ctrl+C to stop.\n")

    try:
        while True:
            round_start = time.time()
            new_bars_total = 0

            for symbol in SYMBOLS:
                df = fetch_bars(symbol)
                if df.empty:
                    continue

                # Only send bars newer than the last one we sent
                cutoff = last_sent.get(symbol)
                new_bars = df[df.index > cutoff] if cutoff else df

                if new_bars.empty:
                    log.info("%s: no new bars since last poll", symbol)
                    continue

                for bar_time, row in new_bars.iterrows():
                    publish_bar(producer, symbol, bar_time, row)
                    log.info(
                        "Published  %-6s  %s  O=%.2f H=%.2f L=%.2f C=%.2f  V=%s",
                        symbol, bar_time.strftime("%H:%M"),
                        row["open"], row["high"], row["low"], row["close"],
                        f"{int(row['volume']):,}",
                    )
                    new_bars_total += 1

                # Remember the latest bar time for this symbol
                last_sent[symbol] = new_bars.index[-1]

            # Flush ensures all buffered messages are actually sent to Kafka
            producer.flush()
            log.info("── Round complete: %d new bars published ──\n", new_bars_total)

            elapsed = time.time() - round_start
            time.sleep(max(0, POLL_INTERVAL_SECONDS - elapsed))

    except KeyboardInterrupt:
        log.info("Stopping producer ...")
    finally:
        producer.close()
        log.info("Producer closed.")


if __name__ == "__main__":
    run()
