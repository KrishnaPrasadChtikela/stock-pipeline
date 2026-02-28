# Stock Market Real-Time Data Pipeline — Design Document

## 1. What This Project Does

A **production-grade real-time data pipeline** that ingests live stock market prices, processes them through a streaming engine, enriches with technical indicators, and displays actionable trading insights on a live dashboard.

**Built for:** Learning and demonstrating Big Data engineering skills with industry-standard tools.

**Real-world use case:** Any trading desk, fintech startup, or investment firm that needs:
- Live price monitoring across multiple stocks
- Automated technical analysis (EMA, VWAP, RSI, MACD, Bollinger Bands)
- Buy/Sell signal generation based on indicator crossovers
- Anomaly detection for unusual price movements

---

## 2. Architecture Overview

```
 ┌─────────────┐     ┌─────────────┐     ┌──────────────┐     ┌────────────┐     ┌────────────────┐
 │   Yahoo     │     │             │     │   PySpark    │     │            │     │   Streamlit    │
 │   Finance   │────▶│   Kafka     │────▶│  Structured  │────▶│ PostgreSQL │────▶│   Trading      │
 │   (yfinance)│     │  (Broker)   │     │  Streaming   │     │  (Storage) │     │   Dashboard    │
 └─────────────┘     └─────────────┘     └──────────────┘     └────────────┘     └────────────────┘
     SOURCE           MESSAGE QUEUE       STREAM PROCESSOR      DATABASE           VISUALIZATION
                                                                    │
                      ┌─────────────┐                               │
                      │   Airflow   │── orchestrates all steps ─────┘
                      │ (Scheduler) │
                      └─────────────┘

 All services run inside Docker containers on a shared network (stock-net).
```

---

## 3. End-to-End Data Flow (Step by Step)

### STEP 1 — Data Ingestion (Producer → Kafka)

**File:** `ingestion/producer.py`
**What happens:**

```
Yahoo Finance API  ──(HTTP)──▶  producer.py  ──(publish)──▶  Kafka Topic: stock-prices-raw
```

1. Producer calls Yahoo Finance API every 60 seconds
2. Fetches 1-minute OHLCV bars (Open, High, Low, Close, Volume) for 5 stocks:
   - **AAPL** (Apple), **GOOGL** (Google), **MSFT** (Microsoft), **AMZN** (Amazon), **TSLA** (Tesla)
3. Each bar is a JSON message published to Kafka topic `stock-prices-raw`
4. Kafka partitions messages by stock symbol (key = symbol)

**Sample Kafka message:**
```json
{
  "symbol": "AAPL",
  "open": 267.50,
  "high": 267.85,
  "low": 267.30,
  "close": 267.60,
  "volume": 125430,
  "bar_time": "2026-02-27T14:30:00+00:00",
  "event_time": "2026-02-27T14:31:05.123456"
}
```

**Why Kafka?** Decouples producer from consumer. If Spark goes down, messages queue up in Kafka and nothing is lost. This is how Netflix, Uber, and LinkedIn handle real-time data.

---

### STEP 2 — Stream Processing (Kafka → Spark → PostgreSQL)

**File:** `processing/spark_job.py`
**What happens:**

```
Kafka Topic  ──(readStream)──▶  PySpark  ──(foreachBatch)──▶  PostgreSQL
                                   │
                                   ├── 1. UPSERT raw bars → stock_prices_raw
                                   │
                                   └── 2. For each symbol:
                                          a. Fetch 60 bars of history from PostgreSQL
                                          b. Merge history + new bars
                                          c. Compute: EMA-5, EMA-20, VWAP, price_change_pct, is_anomaly
                                          d. UPSERT enriched bars → stock_prices_processed
```

1. PySpark Structured Streaming reads from Kafka every 30 seconds (micro-batch)
2. Each micro-batch has ~1-5 new bars per symbol
3. **Raw bars** are inserted into `stock_prices_raw` (idempotent — duplicates are skipped)
4. For each symbol, Spark pulls 60 bars of history from PostgreSQL to warm up EMA calculations
5. Technical indicators are computed in pandas:

| Indicator | Formula | Trading Purpose |
|-----------|---------|-----------------|
| **EMA-5** | Exponential Moving Average (5-bar) | Short-term trend direction |
| **EMA-20** | Exponential Moving Average (20-bar) | Medium-term trend direction |
| **VWAP** | Cumulative(TypicalPrice x Volume) / Cumulative(Volume), resets daily | Institutional benchmark — above VWAP = bullish |
| **price_change_pct** | (close - prev_close) / prev_close x 100 | Per-bar momentum |
| **is_anomaly** | True if abs(price_change_pct) > 3% | Unusual move detection |

6. Enriched bars are upserted into `stock_prices_processed`

**Why pull history from PostgreSQL?** EMA is stateful — each value depends on the previous one. A micro-batch with only 2-3 bars can't compute meaningful EMA. By pulling 60 bars of history, we get accurate indicator values. This is the standard Lambda/Kappa architecture pattern.

---

### STEP 3 — Storage (PostgreSQL)

**File:** `postgres/init/01_create_tables.sql`

Two tables:

**`stock_prices_raw`** — Raw OHLCV bars as received from Yahoo Finance
```sql
| id | symbol | open   | high   | low    | close  | volume | bar_time            | ingested_at         |
|----|--------|--------|--------|--------|--------|--------|---------------------|---------------------|
| 1  | AAPL   | 267.50 | 267.85 | 267.30 | 267.60 | 125430 | 2026-02-27 14:30:00 | 2026-02-27 14:31:05 |
```

**`stock_prices_processed`** — Enriched bars with computed indicators
```sql
| id | symbol | open   | high   | low    | close  | volume | bar_time            | ema_5  | ema_20 | vwap   | price_change_pct | is_anomaly |
|----|--------|--------|--------|--------|--------|--------|---------------------|--------|--------|--------|------------------|------------|
| 1  | AAPL   | 267.50 | 267.85 | 267.30 | 267.60 | 125430 | 2026-02-27 14:30:00 | 267.55 | 267.62 | 267.48 | 0.0375           | false      |
```

Both tables use `UNIQUE(symbol, bar_time)` constraint with `ON CONFLICT` upsert for idempotency.

---

### STEP 4 — Dashboard (PostgreSQL → Streamlit)

**File:** `dashboard/app.py`

```
PostgreSQL  ──(SQL query)──▶  Streamlit  ──(Plotly charts)──▶  Browser at :8501
```

The dashboard reads from `stock_prices_processed` and computes additional indicators in real-time:

| Chart Panel | What It Shows | How Traders Use It |
|-------------|---------------|-------------------|
| **Candlestick + EMA + VWAP + Bollinger Bands** | Price action with trend overlays | Identify support/resistance levels and trend direction |
| **Volume bars** | Trading volume per minute | Confirm price moves — high volume = strong conviction |
| **RSI (14)** | Relative Strength Index (0-100) | Below 30 = oversold (buy), Above 70 = overbought (sell) |
| **MACD (12,26,9)** | Moving Average Convergence Divergence | Signal line crossover = trend change |

**Signal Generation Logic:**
```
STRONG BUY  = RSI < 35  AND  MACD > Signal  AND  EMA5 > EMA20
BUY         = RSI < 45  AND  MACD > Signal
HOLD        = default
SELL        = RSI > 55  AND  MACD < Signal
STRONG SELL = RSI > 65  AND  MACD < Signal  AND  EMA5 < EMA20
```

Dashboard auto-refreshes every 30 seconds (configurable in sidebar).

---

### STEP 5 — Orchestration (Airflow)

**File:** `airflow/dags/stock_pipeline_dag.py`

```
check_market_open → check_kafka_health → check_postgres_health
                                              │
                                      ┌───────┴───────┐
                                      ▼               ▼
                                start_producer   start_spark_job
                                      │               │
                                      └───────┬───────┘
                                              ▼
                                       validate_data
                                              │
                                              ▼
                                    log_pipeline_summary
```

Airflow runs the DAG every 30 minutes on weekdays during market hours (9:30 AM - 4:00 PM ET). It:
1. Checks if the stock market is open
2. Verifies Kafka and PostgreSQL are healthy
3. Starts the producer and Spark job in parallel
4. Validates data was written correctly
5. Logs a summary

---

## 4. Technology Stack

| Layer | Technology | Version | Purpose |
|-------|-----------|---------|---------|
| **Message Broker** | Apache Kafka | 7.5.3 (Confluent) | Real-time message streaming |
| **Stream Processing** | Apache Spark | 3.5.3 | Structured Streaming with micro-batches |
| **Orchestration** | Apache Airflow | 2.8.1 | DAG-based pipeline scheduling |
| **Database** | PostgreSQL | 15 | Time-series storage for OHLCV + indicators |
| **Dashboard** | Streamlit + Plotly | 1.31 / 5.19 | Interactive trading charts |
| **Coordination** | Apache Zookeeper | 7.5.3 | Kafka cluster coordination |
| **Containerization** | Docker Compose | - | All 9 services in isolated containers |
| **Data Source** | Yahoo Finance (yfinance) | 1.2.0 | Free real-time stock data |
| **Language** | Python | 3.11 | All application code |

---

## 5. Infrastructure — 9 Docker Containers

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Docker Network: stock-net                    │
│                                                                     │
│  ┌───────────┐  ┌───────┐  ┌──────────┐  ┌────────────────────┐   │
│  │ Zookeeper │─▶│ Kafka │─▶│ Kafka-UI │  │ Airflow (3 containers)│ │
│  │  :2181    │  │ :9092 │  │  :8080   │  │ init + web(:8081)     │ │
│  └───────────┘  │ :29092│  └──────────┘  │       + scheduler     │ │
│                 └───────┘                └────────────────────────┘ │
│                                                                     │
│  ┌────────────┐  ┌──────────────┐  ┌───────────┐  ┌───────────┐   │
│  │ PostgreSQL │  │ Spark Master │  │  Spark    │  │ Streamlit │   │
│  │   :5432    │  │  :8082,:7077 │  │  Worker   │  │   :8501   │   │
│  └────────────┘  └──────────────┘  └───────────┘  └───────────┘   │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 6. Verified Data Results

**Test run: 2026-02-27 (full trading day)**

| Metric | Value |
|--------|-------|
| Stocks tracked | AAPL, AMZN, GOOGL, MSFT, TSLA |
| Total raw bars ingested | 1,950 (390 per symbol) |
| Total enriched bars | 1,950 |
| Time range | 14:30 UTC - 20:59 UTC (full market day) |
| Anomalies detected | 0 (normal trading day) |

**Per-symbol summary:**

| Symbol | Bars | Avg EMA-5 | Avg EMA-20 | Avg VWAP | Avg Change % |
|--------|------|-----------|------------|----------|--------------|
| AAPL | 390 | $267.52 | $267.62 | $268.84 | -0.0055% |
| AMZN | 390 | $208.27 | $208.22 | $207.74 | +0.0040% |
| GOOGL | 390 | $307.70 | $307.63 | $307.82 | +0.0050% |
| MSFT | 390 | $393.97 | $393.94 | $393.96 | +0.0010% |
| TSLA | 390 | $401.47 | $401.50 | $402.83 | -0.0002% |

---

## 7. Dashboard UIs

| URL | Service | What You See |
|-----|---------|-------------|
| `http://localhost:8501` | **Streamlit Dashboard** | Candlestick charts, RSI, MACD, Bollinger Bands, Buy/Sell signals |
| `http://localhost:8080` | **Kafka-UI** | Topics, messages, consumer groups, partition offsets |
| `http://localhost:8081` | **Airflow UI** | DAG runs, task status, logs (login: admin / admin123) |
| `http://localhost:8082` | **Spark Master UI** | Worker nodes, running jobs, completed jobs |

---

## 8. Project File Structure

```
stock-pipeline/
├── docker-compose.yml           # 9 Docker services
├── .env                         # Credentials and ports
├── setup.sh                     # One-time install script
├── start.sh                     # Boot the full pipeline
├── stop.sh                      # Clean shutdown
├── requirements-local.txt       # Python packages
│
├── ingestion/
│   ├── producer.py              # Kafka producer (Yahoo Finance → Kafka)
│   ├── consumer_test.py         # Verify Kafka messages
│   └── requirements.txt
│
├── processing/
│   ├── spark_job.py             # PySpark Structured Streaming
│   ├── spark_submit.sh          # Submit helper (local or Docker mode)
│   ├── verify_output.py         # Verify PostgreSQL data
│   └── requirements.txt
│
├── airflow/
│   └── dags/
│       └── stock_pipeline_dag.py  # Full pipeline orchestration DAG
│
├── dashboard/
│   ├── app.py                   # Streamlit trading dashboard
│   ├── Dockerfile               # Dashboard container
│   └── requirements.txt
│
└── postgres/
    └── init/
        └── 01_create_tables.sql  # Database schema
```

---

## 9. How to Run

```bash
# One-time setup (installs Docker, Spark, Python, packages)
bash setup.sh

# Start everything (9 containers + producer + Spark job)
bash start.sh

# Stop everything
bash stop.sh              # keep data
bash stop.sh --clean      # delete all data
```

---

## 10. Key Design Decisions

| Decision | Why |
|----------|-----|
| Kafka for message queue | Fault-tolerant, replayable, industry standard for real-time pipelines |
| Spark Structured Streaming | Micro-batch model gives exactly-once semantics with checkpoint recovery |
| PostgreSQL over time-series DB | Simpler setup, UPSERT support, familiar SQL for analytics |
| foreachBatch + psycopg2 | More control than JDBC sink — allows history lookup for EMA warmup |
| Indicators in pandas (not Spark) | 1-min bars are tiny (<1000 rows per batch) — pandas is faster for small data |
| Docker Compose | Single command to spin up 9 services with networking, volumes, health checks |
| yfinance (free data) | No API key required, real market data, sufficient for learning/demo |
