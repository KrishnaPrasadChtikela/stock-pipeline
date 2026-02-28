"""
╔══════════════════════════════════════════════════════════════╗
║  STEP 5 — Streamlit Trading Dashboard                        ║
║                                                              ║
║  Shows the output of the full data pipeline:                 ║
║    • Candlestick chart  (OHLCV bars from PostgreSQL)         ║
║    • EMA 5 / EMA 20 overlays (from Spark-processed table)    ║
║    • VWAP line                                               ║
║    • RSI (14)  — computed here in pandas                     ║
║    • MACD (12, 26, 9) — computed here in pandas              ║
║    • Volume bars                                             ║
║    • Signal panel: STRONG BUY / BUY / HOLD / SELL           ║
║    • Pipeline stats (how many bars Kafka/Spark produced)     ║
║                                                              ║
║  Auto-refreshes every N seconds (configurable in sidebar).   ║
╚══════════════════════════════════════════════════════════════╝

Run locally:
    pip install -r requirements.txt
    streamlit run app.py

Run in Docker:
    docker compose up -d
    Open http://localhost:8501
"""

import logging
import os

import pandas as pd
import numpy as np
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import psycopg2
import streamlit as st
from streamlit_autorefresh import st_autorefresh

# ─────────────────────────────────────────────────────────────
#  CONFIGURATION
# ─────────────────────────────────────────────────────────────
DB_CONF = {
    "host":     os.getenv("DB_HOST",     "localhost"),
    "port":     int(os.getenv("DB_PORT", "5432")),
    "dbname":   os.getenv("DB_NAME",     "stockdb"),
    "user":     os.getenv("DB_USER",     "admin"),
    "password": os.getenv("DB_PASSWORD", "admin123"),
}

SYMBOLS = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA"]

# Signal colour map
SIGNAL_STYLE = {
    "STRONG BUY":  {"color": "#00c853", "icon": "⬆⬆"},
    "BUY":         {"color": "#69f0ae", "icon": "⬆"},
    "HOLD":        {"color": "#ffd740", "icon": "➡"},
    "SELL":        {"color": "#ff6d00", "icon": "⬇"},
    "STRONG SELL": {"color": "#d50000", "icon": "⬇⬇"},
    "NO DATA":     {"color": "#888888", "icon": "—"},
}

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────
#  DATABASE QUERIES
#  Fresh connection per query — never cache psycopg2 connection
#  objects because they go stale silently after a few minutes.
# ─────────────────────────────────────────────────────────────
def query(sql: str, params=None) -> pd.DataFrame:
    """Open a fresh connection, run the query, close immediately."""
    try:
        with psycopg2.connect(**DB_CONF) as conn:
            return pd.read_sql(sql, conn, params=params)
    except Exception as exc:
        log.error("DB query failed: %s", exc)
        return pd.DataFrame()


def load_bars(symbol: str, limit: int = 390) -> pd.DataFrame:
    """
    Load the most recent `limit` 1-minute bars for a symbol.
    390 bars = one full trading day (6.5 hours × 60 minutes).
    Uses the processed table (has EMA + VWAP from Spark).
    Falls back to raw table if processed is empty.
    """
    sql = """
        SELECT bar_time, open, high, low, close, volume,
               ema_5, ema_20, vwap, price_change_pct, is_anomaly
        FROM   stock_prices_processed
        WHERE  symbol = %s
        ORDER  BY bar_time DESC
        LIMIT  %s
    """
    df = query(sql, (symbol, limit))

    if df.empty:
        # Fallback: raw table (no EMA/VWAP columns)
        sql_raw = """
            SELECT bar_time, open, high, low, close, volume,
                   NULL::float AS ema_5, NULL::float AS ema_20,
                   NULL::float AS vwap,  NULL::float AS price_change_pct,
                   FALSE AS is_anomaly
            FROM   stock_prices_raw
            WHERE  symbol = %s
            ORDER  BY bar_time DESC
            LIMIT  %s
        """
        df = query(sql_raw, (symbol, limit))

    if df.empty:
        return df

    df = df.sort_values("bar_time").reset_index(drop=True)
    df["bar_time"] = pd.to_datetime(df["bar_time"])
    return df


def load_pipeline_stats() -> dict:
    """Pipeline health: row counts in raw and processed tables for today."""
    sql = """
        SELECT
            (SELECT COUNT(*) FROM stock_prices_raw       WHERE bar_time::date = CURRENT_DATE) AS raw_today,
            (SELECT COUNT(*) FROM stock_prices_processed WHERE bar_time::date = CURRENT_DATE) AS proc_today,
            (SELECT COUNT(DISTINCT symbol) FROM stock_prices_raw WHERE bar_time::date = CURRENT_DATE) AS symbols_today,
            (SELECT MAX(bar_time) FROM stock_prices_raw) AS last_bar
    """
    df = query(sql)
    if df.empty:
        return {}
    return df.iloc[0].to_dict()


# ─────────────────────────────────────────────────────────────
#  TECHNICAL INDICATORS  (pandas — runs in Streamlit)
# ─────────────────────────────────────────────────────────────

def compute_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    """
    RSI = 100 - 100 / (1 + RS)   where RS = avg_gain / avg_loss
    Uses Wilder's smoothing (ewm with alpha = 1/period).
    """
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = (-delta).clip(lower=0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    return 100 - (100 / (1 + rs))


def compute_macd(series: pd.Series, fast=12, slow=26, signal=9):
    """
    Returns (macd_line, signal_line, histogram) as pandas Series.
    MACD line = EMA(fast) − EMA(slow)
    Signal     = EMA(signal periods) of MACD line
    Histogram  = MACD line − Signal
    """
    ema_fast   = series.ewm(span=fast,   adjust=False).mean()
    ema_slow   = series.ewm(span=slow,   adjust=False).mean()
    macd_line  = ema_fast - ema_slow
    sig_line   = macd_line.ewm(span=signal, adjust=False).mean()
    histogram  = macd_line - sig_line
    return macd_line, sig_line, histogram


def compute_bollinger(series: pd.Series, period=20, num_std=2):
    """Returns (upper, middle, lower) Bollinger Band series."""
    middle = series.rolling(period).mean()
    std    = series.rolling(period).std()
    return middle + num_std * std, middle, middle - num_std * std


def enrich_df(df: pd.DataFrame) -> pd.DataFrame:
    """Add all indicator columns to the OHLCV DataFrame."""
    df = df.copy()
    close = df["close"]

    df["rsi"]                    = compute_rsi(close)
    df["macd"], df["macd_sig"], df["macd_hist"] = compute_macd(close)
    df["bb_upper"], df["bb_mid"], df["bb_lower"] = compute_bollinger(close)

    # If Spark EMA columns are missing, compute them here
    if df["ema_5"].isna().all():
        df["ema_5"]  = close.ewm(span=5,  adjust=False).mean()
    if df["ema_20"].isna().all():
        df["ema_20"] = close.ewm(span=20, adjust=False).mean()

    # VWAP (intraday, reset each day)
    if df["vwap"].isna().all():
        typical = (df["high"] + df["low"] + df["close"]) / 3
        df["vwap"] = (typical * df["volume"]).cumsum() / df["volume"].cumsum()

    return df


def generate_signal(df: pd.DataFrame) -> str:
    """
    Simple rule-based signal using RSI + MACD crossover + EMA trend.

    Rules:
      STRONG BUY  : RSI < 35  AND MACD > signal AND EMA5 > EMA20
      BUY         : RSI < 45  AND MACD > signal
      STRONG SELL : RSI > 65  AND MACD < signal AND EMA5 < EMA20
      SELL        : RSI > 55  AND MACD < signal
      HOLD        : everything else

    ⚠️  These are simple educational rules, not financial advice.
    Always do your own research before trading.
    """
    if len(df) < 27:     # need at least 27 bars for MACD(26)
        return "NO DATA"

    last = df.iloc[-1]
    rsi   = last["rsi"]
    macd  = last["macd"]
    sig   = last["macd_sig"]
    ema5  = last["ema_5"]
    ema20 = last["ema_20"]

    if pd.isna(rsi) or pd.isna(macd):
        return "NO DATA"

    if rsi < 35 and macd > sig and ema5 > ema20:
        return "STRONG BUY"
    if rsi < 45 and macd > sig:
        return "BUY"
    if rsi > 65 and macd < sig and ema5 < ema20:
        return "STRONG SELL"
    if rsi > 55 and macd < sig:
        return "SELL"
    return "HOLD"


# ─────────────────────────────────────────────────────────────
#  CHART BUILDER
# ─────────────────────────────────────────────────────────────

def build_chart(df: pd.DataFrame, symbol: str) -> go.Figure:
    """
    Multi-panel Plotly chart:
      Row 1 (60%): Candlestick + EMA5 + EMA20 + VWAP + Bollinger Bands
      Row 2 (20%): RSI with 30/70 reference lines
      Row 3 (20%): MACD histogram + signal lines
    Volume is shown as coloured bars on the bottom of the candle panel.
    """
    fig = make_subplots(
        rows=4, cols=1,
        shared_xaxes=True,
        row_heights=[0.50, 0.15, 0.20, 0.15],
        vertical_spacing=0.03,
        subplot_titles=(f"{symbol} — 1-min Candles", "Volume", "RSI (14)", "MACD (12/26/9)"),
    )

    t = df["bar_time"]

    # ── Candlesticks ──────────────────────────────────────────
    fig.add_trace(go.Candlestick(
        x=t, open=df["open"], high=df["high"], low=df["low"], close=df["close"],
        name="OHLC",
        increasing_line_color="#26a69a",
        decreasing_line_color="#ef5350",
    ), row=1, col=1)

    # ── EMA 5 & 20 ────────────────────────────────────────────
    fig.add_trace(go.Scatter(x=t, y=df["ema_5"],  name="EMA 5",
                             line=dict(color="#ffeb3b", width=1)), row=1, col=1)
    fig.add_trace(go.Scatter(x=t, y=df["ema_20"], name="EMA 20",
                             line=dict(color="#ff9800", width=1)), row=1, col=1)

    # ── VWAP ──────────────────────────────────────────────────
    fig.add_trace(go.Scatter(x=t, y=df["vwap"], name="VWAP",
                             line=dict(color="#e040fb", width=1.5, dash="dot")), row=1, col=1)

    # ── Bollinger Bands ───────────────────────────────────────
    fig.add_trace(go.Scatter(x=t, y=df["bb_upper"], name="BB Upper",
                             line=dict(color="rgba(66,165,245,0.5)", width=1)), row=1, col=1)
    fig.add_trace(go.Scatter(x=t, y=df["bb_lower"], name="BB Lower",
                             line=dict(color="rgba(66,165,245,0.5)", width=1),
                             fill="tonexty",
                             fillcolor="rgba(66,165,245,0.05)"), row=1, col=1)

    # ── Anomaly markers ───────────────────────────────────────
    anomalies = df[df["is_anomaly"] == True]
    if not anomalies.empty:
        fig.add_trace(go.Scatter(
            x=anomalies["bar_time"], y=anomalies["high"] * 1.002,
            mode="markers", marker=dict(symbol="triangle-up", color="#ff1744", size=10),
            name="Anomaly",
        ), row=1, col=1)

    # ── Volume bars ───────────────────────────────────────────
    colours = ["#26a69a" if c >= o else "#ef5350"
               for c, o in zip(df["close"], df["open"])]
    fig.add_trace(go.Bar(x=t, y=df["volume"], name="Volume",
                         marker_color=colours, showlegend=False), row=2, col=1)

    # ── RSI ───────────────────────────────────────────────────
    fig.add_trace(go.Scatter(x=t, y=df["rsi"], name="RSI",
                             line=dict(color="#00e5ff", width=1.5)), row=3, col=1)
    fig.add_hline(y=70, line=dict(color="red",   width=1, dash="dash"), row=3, col=1)
    fig.add_hline(y=30, line=dict(color="green", width=1, dash="dash"), row=3, col=1)
    fig.add_hrect(y0=70, y1=100, fillcolor="rgba(239,83,80,0.08)",  line_width=0, row=3, col=1)
    fig.add_hrect(y0=0,  y1=30,  fillcolor="rgba(38,166,154,0.08)", line_width=0, row=3, col=1)

    # ── MACD ──────────────────────────────────────────────────
    hist_colours = ["#26a69a" if v >= 0 else "#ef5350" for v in df["macd_hist"]]
    fig.add_trace(go.Bar(x=t, y=df["macd_hist"], name="Histogram",
                         marker_color=hist_colours, showlegend=False), row=4, col=1)
    fig.add_trace(go.Scatter(x=t, y=df["macd"],     name="MACD",
                             line=dict(color="#00e5ff", width=1.2)), row=4, col=1)
    fig.add_trace(go.Scatter(x=t, y=df["macd_sig"], name="Signal",
                             line=dict(color="#ff6d00", width=1.2)), row=4, col=1)

    # ── Layout ────────────────────────────────────────────────
    fig.update_layout(
        height=700,
        paper_bgcolor="#0e1117",
        plot_bgcolor="#0e1117",
        font=dict(color="#e0e0e0"),
        xaxis_rangeslider_visible=False,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, bgcolor="rgba(0,0,0,0)"),
        margin=dict(l=0, r=0, t=40, b=0),
    )
    fig.update_xaxes(gridcolor="#1e1e2e", showgrid=True)
    fig.update_yaxes(gridcolor="#1e1e2e", showgrid=True)

    return fig


# ─────────────────────────────────────────────────────────────
#  STREAMLIT PAGE
# ─────────────────────────────────────────────────────────────

def main():
    st.set_page_config(
        page_title="Stock Pipeline Dashboard",
        page_icon="📈",
        layout="wide",
        initial_sidebar_state="expanded",
    )

    # ── Dark theme CSS ────────────────────────────────────────
    st.markdown("""
    <style>
    .main { background-color: #0e1117; }
    .block-container { padding-top: 1rem; }
    .signal-box {
        padding: 12px 20px; border-radius: 8px; text-align: center;
        font-size: 1.4rem; font-weight: bold; margin: 6px 0;
    }
    .metric-row { display: flex; gap: 16px; }
    </style>
    """, unsafe_allow_html=True)

    # ── Sidebar ───────────────────────────────────────────────
    with st.sidebar:
        st.title("📈 Stock Pipeline")
        st.caption("Kafka → PySpark → PostgreSQL")
        st.divider()

        selected_symbol = st.selectbox("Symbol", SYMBOLS, index=0)
        bar_limit       = st.slider("Bars to show", 30, 390, 120,
                                    help="390 = full trading day (1-min bars)")
        refresh_sec     = st.slider("Auto-refresh (sec)", 15, 300, 30)

        # Non-blocking auto-refresh — triggers a full page rerun via
        # a tiny JavaScript component without sleeping the Python thread.
        # The user can still click, scroll, and interact while waiting.
        count = st_autorefresh(interval=refresh_sec * 1000, key="autorefresh")
        st.caption(f"🔄 Refresh #{count} · every {refresh_sec}s")

        st.divider()
        st.subheader("Signals — All Symbols")

        # Show a signal badge for every symbol
        for sym in SYMBOLS:
            sym_df = load_bars(sym, limit=60)
            if not sym_df.empty:
                sym_df  = enrich_df(sym_df)
                signal  = generate_signal(sym_df)
                last_px = sym_df.iloc[-1]["close"]
                chg     = sym_df.iloc[-1]["price_change_pct"] or 0
                style   = SIGNAL_STYLE[signal]
                arrow   = "▲" if chg >= 0 else "▼"
                colour  = "#26a69a" if chg >= 0 else "#ef5350"
                st.markdown(
                    f"**{sym}**  "
                    f"<span style='color:{colour}'>{arrow} ${last_px:.2f} ({chg:+.2f}%)</span>  "
                    f"<span style='background:{style['color']};color:#000;"
                    f"padding:2px 8px;border-radius:4px;font-weight:bold'>"
                    f"{style['icon']} {signal}</span>",
                    unsafe_allow_html=True,
                )
            else:
                st.markdown(f"**{sym}**  ⏳ waiting for data...")

        st.divider()
        st.caption("⚠️ Educational only. Not financial advice.")

    # ── Main area ─────────────────────────────────────────────
    # Header row
    col_title, col_time = st.columns([3, 1])
    with col_title:
        st.title(f"📊 {selected_symbol}")
    with col_time:
        st.caption(f"Last refresh: {pd.Timestamp.now().strftime('%H:%M:%S')}")

    # ── Pipeline stats ────────────────────────────────────────
    stats = load_pipeline_stats()
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Raw bars today",       stats.get("raw_today",     "—"))
    c2.metric("Processed bars today", stats.get("proc_today",    "—"))
    c3.metric("Active symbols",       stats.get("symbols_today", "—"))
    last_bar = stats.get("last_bar")
    c4.metric("Last bar time",
              pd.Timestamp(last_bar).strftime("%H:%M:%S") if last_bar else "—")

    st.divider()

    # ── Load selected symbol ──────────────────────────────────
    df = load_bars(selected_symbol, limit=bar_limit)

    if df.empty:
        st.warning(
            f"No data for **{selected_symbol}** yet.\n\n"
            "Make sure:\n"
            "1. Docker containers are running: `docker compose ps`\n"
            "2. Producer is running: `python ingestion/producer.py`\n"
            "3. It's a US market trading day (Mon–Fri, 9:30–16:00 ET)"
        )
        # Still show refresh countdown
    else:
        df = enrich_df(df)
        signal = generate_signal(df)
        style  = SIGNAL_STYLE[signal]
        last   = df.iloc[-1]

        # ── Key metrics ───────────────────────────────────────
        col_price, col_signal, col_rsi, col_macd, col_vwap = st.columns(5)

        col_price.metric(
            "Last close",
            f"${last['close']:.2f}",
            delta=f"{last['price_change_pct']:+.2f}%" if pd.notna(last["price_change_pct"]) else None,
        )
        col_signal.markdown(
            f"<div class='signal-box' style='background:{style['color']};color:#000'>"
            f"{style['icon']} {signal}</div>",
            unsafe_allow_html=True,
        )
        col_rsi.metric(
            "RSI (14)",
            f"{last['rsi']:.1f}" if pd.notna(last["rsi"]) else "—",
            delta="Overbought" if (pd.notna(last["rsi"]) and last["rsi"] > 70)
                  else ("Oversold" if (pd.notna(last["rsi"]) and last["rsi"] < 30) else None),
        )
        col_macd.metric(
            "MACD",
            f"{last['macd']:.3f}" if pd.notna(last["macd"]) else "—",
            delta=f"Signal: {last['macd_sig']:.3f}" if pd.notna(last["macd_sig"]) else None,
        )
        col_vwap.metric(
            "VWAP",
            f"${last['vwap']:.2f}" if pd.notna(last["vwap"]) else "—",
            delta=f"{'Above' if last['close'] > (last['vwap'] or 0) else 'Below'} VWAP",
        )

        # ── Chart ─────────────────────────────────────────────
        st.plotly_chart(build_chart(df, selected_symbol), use_container_width=True)

        # ── Signal explanation ────────────────────────────────
        with st.expander("How is this signal calculated?"):
            st.markdown(f"""
| Condition | Value |
|-----------|-------|
| RSI (14) | **{last['rsi']:.1f}** — overbought > 70, oversold < 30 |
| MACD vs Signal | **{'Bullish ▲' if last['macd'] > last['macd_sig'] else 'Bearish ▼'}** (MACD {last['macd']:.3f} vs Signal {last['macd_sig']:.3f}) |
| EMA 5 vs EMA 20 | **{'Bullish ▲' if last['ema_5'] > last['ema_20'] else 'Bearish ▼'}** (EMA5 {last['ema_5']:.2f} vs EMA20 {last['ema_20']:.2f}) |
| Price vs VWAP | **{'Above ▲' if last['close'] > last['vwap'] else 'Below ▼'}** (Close {last['close']:.2f} vs VWAP {last['vwap']:.2f}) |

**Signal rules:**
- `STRONG BUY` — RSI < 35 **AND** MACD > Signal **AND** EMA5 > EMA20
- `BUY`         — RSI < 45 **AND** MACD > Signal
- `STRONG SELL` — RSI > 65 **AND** MACD < Signal **AND** EMA5 < EMA20
- `SELL`        — RSI > 55 **AND** MACD < Signal
- `HOLD`        — everything else

> ⚠️ These are simple educational rules for learning technical analysis.
> Always apply your own judgment and risk management before trading.
""")

    # ── Pipeline Architecture diagram ────────────────────────
    with st.expander("Pipeline Architecture"):
        st.markdown("""
```
yfinance (free, ~1-2 min delay)
       │
       │ 1-min OHLCV bars (JSON)
       ▼
 producer.py ──────────► Kafka topic: stock-prices-raw
   (Python)                    │
                               │ Structured Streaming
                               ▼
                         spark_job.py
                          (PySpark)
                         • EMA 5/20
                         • VWAP
                         • Anomaly flag
                               │
                 ┌─────────────┴─────────────────┐
                 ▼                               ▼
        stock_prices_raw             stock_prices_processed
           (PostgreSQL)                  (PostgreSQL)
                               │
                               ▼
                         dashboard/app.py
                          (Streamlit)
                         • RSI (14)
                         • MACD (12/26/9)
                         • Bollinger Bands
                         • BUY/SELL signals
                               │
                    Airflow DAG orchestrates all of this
```
        """)

    # Auto-refresh is handled by st_autorefresh() in the sidebar.
    # No sleep needed here — the JS component triggers a rerun automatically.


if __name__ == "__main__":
    main()
