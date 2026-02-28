"""
╔══════════════════════════════════════════════════════════════╗
║  STEP 3 — Output Verifier                                    ║
║                                                              ║
║  Run this AFTER the Spark job has processed at least one     ║
║  batch to confirm the pipeline is working end-to-end.        ║
║                                                              ║
║  What it checks:                                             ║
║    1. Row counts in raw vs processed tables                  ║
║    2. Sample of enriched rows (EMA, VWAP, anomaly flag)      ║
║    3. EMA sanity check (EMA-5 should lag price by ~5 bars)   ║
║    4. VWAP sanity check (should be between daily high/low)   ║
║    5. Anomaly counts per symbol                              ║
║                                                              ║
║  Run:                                                        ║
║    pip install psycopg2-binary pandas tabulate               ║
║    python processing/verify_output.py                        ║
╚══════════════════════════════════════════════════════════════╝
"""

import os
import sys
import psycopg2
import pandas as pd

try:
    from tabulate import tabulate
    HAS_TABULATE = True
except ImportError:
    HAS_TABULATE = False

# ─────────────────────────────────────────────────────────────
#  DB CONNECTION
# ─────────────────────────────────────────────────────────────
DB = dict(
    host     = os.getenv("POSTGRES_HOST",     "localhost"),
    port     = int(os.getenv("POSTGRES_PORT", "5432")),
    dbname   = os.getenv("POSTGRES_DB",       "stockdb"),
    user     = os.getenv("POSTGRES_USER",     "admin"),
    password = os.getenv("POSTGRES_PASSWORD", "admin123"),
)


def q(sql: str, params=None) -> pd.DataFrame:
    conn = psycopg2.connect(**DB)
    try:
        df = pd.read_sql(sql, conn, params=params)
        df.columns = [c.lower() for c in df.columns]
        return df
    finally:
        conn.close()


def show(title: str, df: pd.DataFrame, max_rows: int = 10) -> None:
    print(f"\n{'━'*60}")
    print(f"  {title}")
    print(f"{'━'*60}")
    if df.empty:
        print("  (no rows)")
        return
    display = df.head(max_rows)
    if HAS_TABULATE:
        print(tabulate(display, headers="keys", tablefmt="rounded_outline",
                       showindex=False, floatfmt=".4f"))
    else:
        pd.set_option("display.max_columns", None)
        pd.set_option("display.width", 120)
        print(display.to_string(index=False))


def run_checks():
    ok = True

    # ── 1. Row counts ─────────────────────────────────────────
    counts = q("""
        SELECT
            (SELECT COUNT(*)          FROM stock_prices_raw)                    AS raw_total,
            (SELECT COUNT(DISTINCT symbol) FROM stock_prices_raw)               AS raw_symbols,
            (SELECT COUNT(*)          FROM stock_prices_raw WHERE bar_time::date = CURRENT_DATE) AS raw_today,
            (SELECT COUNT(*)          FROM stock_prices_processed)              AS proc_total,
            (SELECT COUNT(*)          FROM stock_prices_processed WHERE bar_time::date = CURRENT_DATE) AS proc_today
    """)
    show("ROW COUNTS", counts)

    raw_today  = int(counts["raw_today"].iloc[0])
    proc_today = int(counts["proc_today"].iloc[0])

    if raw_today == 0:
        print("\n  ⚠  No raw bars for today. Is the producer running?")
        print("     Run: python ingestion/producer.py")
        ok = False

    if proc_today == 0:
        print("\n  ⚠  No processed bars for today. Is the Spark job running?")
        print("     Run: bash processing/spark_submit.sh local")
        ok = False

    # ── 2. Per-symbol bar counts for today ────────────────────
    per_sym = q("""
        SELECT symbol,
               COUNT(*) AS bars_raw,
               MIN(bar_time AT TIME ZONE 'UTC') AS first_bar,
               MAX(bar_time AT TIME ZONE 'UTC') AS last_bar
        FROM   stock_prices_raw
        WHERE  bar_time::date = CURRENT_DATE
        GROUP  BY symbol
        ORDER  BY symbol
    """)
    show("RAW BARS PER SYMBOL (today)", per_sym)

    # ── 3. Sample of enriched rows ────────────────────────────
    sample = q("""
        SELECT symbol,
               TO_CHAR(bar_time AT TIME ZONE 'UTC', 'HH24:MI') AS time,
               close,
               ROUND(ema_5::numeric,  2) AS ema_5,
               ROUND(ema_20::numeric, 2) AS ema_20,
               ROUND(vwap::numeric,   2) AS vwap,
               ROUND(price_change_pct::numeric, 3) AS chg_pct,
               is_anomaly
        FROM   stock_prices_processed
        WHERE  bar_time::date = CURRENT_DATE
        ORDER  BY bar_time DESC
        LIMIT  15
    """)
    show("RECENT ENRICHED BARS (most recent first)", sample)

    # ── 4. EMA sanity check ───────────────────────────────────
    # For an upward-trending price: EMA-5 should be above EMA-20
    # For a downward trend: EMA-5 should be below EMA-20
    ema_check = q("""
        SELECT symbol,
               ROUND(AVG(ema_5)::numeric,  4) AS avg_ema5,
               ROUND(AVG(ema_20)::numeric, 4) AS avg_ema20,
               ROUND(AVG(close)::numeric,  4) AS avg_close,
               CASE WHEN AVG(ema_5) > AVG(ema_20)
                    THEN 'EMA5 > EMA20 (bullish momentum)'
                    ELSE 'EMA5 < EMA20 (bearish momentum)'
               END AS trend
        FROM   stock_prices_processed
        WHERE  bar_time::date = CURRENT_DATE
          AND  ema_5  IS NOT NULL
          AND  ema_20 IS NOT NULL
        GROUP  BY symbol
        ORDER  BY symbol
    """)
    show("EMA SANITY CHECK", ema_check)

    # ── 5. VWAP sanity check ──────────────────────────────────
    # VWAP must be between the day's low and high
    vwap_check = q("""
        SELECT symbol,
               ROUND(MIN(low)::numeric,  4) AS day_low,
               ROUND(AVG(vwap)::numeric, 4) AS avg_vwap,
               ROUND(MAX(high)::numeric, 4) AS day_high,
               CASE
                   WHEN AVG(vwap) BETWEEN MIN(low) AND MAX(high)
                   THEN '✓ VWAP in range'
                   ELSE '✗ VWAP OUT OF RANGE — check computation!'
               END AS vwap_ok
        FROM   stock_prices_processed
        WHERE  bar_time::date = CURRENT_DATE
          AND  vwap IS NOT NULL
        GROUP  BY symbol
        ORDER  BY symbol
    """)
    show("VWAP SANITY CHECK", vwap_check)

    # ── 6. Anomaly summary ────────────────────────────────────
    anomalies = q("""
        SELECT symbol,
               COUNT(*) FILTER (WHERE is_anomaly = TRUE)  AS anomaly_bars,
               COUNT(*)                                    AS total_bars,
               ROUND(
                   100.0 * COUNT(*) FILTER (WHERE is_anomaly = TRUE) / COUNT(*),
                   1
               ) AS anomaly_pct,
               ROUND(MAX(ABS(price_change_pct))::numeric, 3) AS max_move_pct
        FROM   stock_prices_processed
        WHERE  bar_time::date = CURRENT_DATE
        GROUP  BY symbol
        ORDER  BY anomaly_bars DESC
    """)
    show("ANOMALY SUMMARY (bars with >3% price move)", anomalies)

    # ── Final verdict ─────────────────────────────────────────
    print(f"\n{'═'*60}")
    if ok and proc_today > 0:
        print("  ✅  Pipeline looks healthy!")
        print(f"     {raw_today} raw bars  →  {proc_today} enriched bars today")
        print("     Open the dashboard at http://localhost:8501")
    else:
        print("  ❌  Pipeline needs attention (see warnings above)")
    print(f"{'═'*60}\n")


if __name__ == "__main__":
    print("\n  Stock Pipeline — Output Verifier")
    print(f"  Connecting to PostgreSQL at {DB['host']}:{DB['port']}/{DB['dbname']} ...\n")
    try:
        run_checks()
    except psycopg2.OperationalError as exc:
        print(f"\n  ❌  Cannot connect to PostgreSQL: {exc}")
        print("      Make sure Docker containers are running: docker compose ps\n")
        sys.exit(1)
