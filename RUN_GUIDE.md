# How to Run the Pipeline Manually — Step by Step

## Prerequisites (one-time, already done)

```bash
bash setup.sh
```

This installed Docker Desktop, Apache Spark, Python 3.11, venv, and all packages.

---

## Before You Start

1. **Open Docker Desktop** from Applications folder
2. Wait for the whale icon in the menu bar to stop animating (engine ready)
3. Open a terminal and `cd` to the project folder:

```bash
cd ~/stock-pipeline
source .venv/bin/activate
```

---

## Step 1 — Start All Docker Containers

```bash
docker compose up -d
```

This starts 9 containers: Zookeeper, Kafka, Kafka-UI, PostgreSQL, Airflow (3), Spark Master, Spark Worker, Streamlit.

**Verify all are running:**

```bash
docker compose ps
```

You should see all containers with status `Up` or `healthy`. Wait ~60 seconds for everything to initialize.

**Check health of key services:**

```bash
# Kafka healthy?
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 2>&1 | head -1

# PostgreSQL healthy?
docker exec postgres pg_isready -U admin -d stockdb

# Tables exist?
docker exec postgres psql -U admin -d stockdb -c "\dt"
```

---

## Step 2 — Run the Kafka Producer (Ingest Stock Data)

```bash
source .venv/bin/activate
python ingestion/producer.py
```

**What this does:**
- Connects to Yahoo Finance API
- Fetches 1-minute OHLCV bars for AAPL, GOOGL, MSFT, AMZN, TSLA
- Publishes each bar as a JSON message to Kafka topic `stock-prices-raw`
- Runs continuously — polls every 60 seconds for new bars

**You'll see output like:**
```
Published  AAPL    14:30  O=272.81 H=272.81 L=269.80 C=269.96  V=1,134,383
Published  AAPL    14:31  O=269.94 H=270.12 L=269.20 C=269.22  V=149,336
...
```

**Let it run for 2-3 minutes**, then press `Ctrl+C` to stop it (or leave it running in the background).

**Verify messages are in Kafka:**

```bash
# Check total message count
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic stock-prices-raw

# Or view messages in Kafka-UI
open http://localhost:8080
```

---

## Step 3 — Run the Spark Job (Process Data)

First, install Python dependencies inside the Spark container:

```bash
docker exec spark-master pip install psycopg2-binary pandas numpy --quiet
```

Clear any old checkpoints (so it processes all messages from the beginning):

```bash
docker exec spark-master rm -rf /tmp/spark-checkpoint/stock-pipeline
```

Run the Spark streaming job:

```bash
docker exec \
  -e KAFKA_BROKERS=kafka:29092 \
  -e POSTGRES_HOST=postgres \
  -e POSTGRES_PORT=5432 \
  -e POSTGRES_DB=stockdb \
  -e POSTGRES_USER=admin \
  -e POSTGRES_PASSWORD=admin123 \
  spark-master \
  /opt/spark/bin/spark-submit \
    --master "local[2]" \
    --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.3" \
    --conf "spark.sql.shuffle.partitions=4" \
    /opt/spark-jobs/spark_job.py
```

**What this does:**
- Reads all messages from Kafka topic `stock-prices-raw`
- Inserts raw bars into PostgreSQL table `stock_prices_raw`
- Computes EMA-5, EMA-20, VWAP, price_change_pct, is_anomaly
- Inserts enriched bars into PostgreSQL table `stock_prices_processed`

**You'll see output like:**
```
Batch 0: received 1950 rows for symbols: ['AAPL', 'AMZN', 'GOOGL', 'MSFT', 'TSLA']
  AAPL: 390 new bars + 0 history bars
  upsert_raw: 390 rows → stock_prices_raw
  upsert_processed: 390 rows → stock_prices_processed
...
```

Wait until you see `Batch 1: empty, skipping` — that means all data is processed. Press `Ctrl+C` to stop.

**Or run it in the background:**

```bash
# Add -d flag to run in background
docker exec -d \
  -e KAFKA_BROKERS=kafka:29092 \
  -e POSTGRES_HOST=postgres \
  -e POSTGRES_PORT=5432 \
  -e POSTGRES_DB=stockdb \
  -e POSTGRES_USER=admin \
  -e POSTGRES_PASSWORD=admin123 \
  spark-master \
  /opt/spark/bin/spark-submit \
    --master "local[2]" \
    --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.3" \
    --conf "spark.sql.shuffle.partitions=4" \
    /opt/spark-jobs/spark_job.py
```

---

## Step 4 — Verify Data in PostgreSQL

```bash
# Row counts
docker exec postgres psql -U admin -d stockdb -c "
  SELECT 'raw' as table_name, COUNT(*) as rows FROM stock_prices_raw
  UNION ALL
  SELECT 'processed', COUNT(*) FROM stock_prices_processed;
"

# Per-symbol breakdown
docker exec postgres psql -U admin -d stockdb -c "
  SELECT symbol, COUNT(*) as bars,
         ROUND(AVG(ema_5)::numeric,2) as avg_ema5,
         ROUND(AVG(vwap)::numeric,2) as avg_vwap
  FROM stock_prices_processed
  GROUP BY symbol ORDER BY symbol;
"

# Sample rows
docker exec postgres psql -U admin -d stockdb -c "
  SELECT symbol, bar_time, close, ema_5, ema_20, vwap, is_anomaly
  FROM stock_prices_processed
  WHERE symbol='AAPL'
  ORDER BY bar_time DESC LIMIT 5;
"
```

---

## Step 5 — Open the Dashboards

```bash
open http://localhost:8501   # Streamlit Trading Dashboard
open http://localhost:8080   # Kafka-UI (see messages/topics)
open http://localhost:8081   # Airflow UI (login: admin / admin123)
open http://localhost:8082   # Spark Master UI (workers/jobs)
```

---

## Step 6 — Stop Everything

```bash
bash stop.sh               # Stop containers, keep data
bash stop.sh --clean       # Stop containers AND delete all data
```

---

## Quick Reference — All Commands in Order

```bash
# 1. Start Docker Desktop (manually from Applications)

# 2. Terminal
cd ~/stock-pipeline
source .venv/bin/activate
docker compose up -d                            # Start containers
sleep 60                                         # Wait for init

# 3. Run producer (new terminal or background)
python ingestion/producer.py                     # Ctrl+C after 2-3 min

# 4. Run Spark job
docker exec spark-master pip install psycopg2-binary pandas numpy --quiet
docker exec spark-master rm -rf /tmp/spark-checkpoint/stock-pipeline
bash processing/spark_submit.sh docker           # Or use the full docker exec command above

# 5. Verify
docker exec postgres psql -U admin -d stockdb -c "SELECT COUNT(*) FROM stock_prices_processed;"

# 6. Open dashboard
open http://localhost:8501

# 7. Stop when done
bash stop.sh
```

---

## Troubleshooting

| Problem | Fix |
|---------|-----|
| `docker compose` not found | Open Docker Desktop first, wait for engine to start |
| Producer says "NoBrokersAvailable" | Kafka not ready yet — wait 30 seconds, retry |
| Spark job fails with "psycopg2 not found" | Run `docker exec spark-master pip install psycopg2-binary` |
| Dashboard shows blank | Spark job hasn't run yet — no data in processed table |
| Port already in use | Run `bash stop.sh` first, then try again |
