# Stock Market Data Pipeline

A hands-on project for learning **Kafka, PySpark, Airflow, and Docker** step by step.

```
Producer → Kafka → PySpark → PostgreSQL → Dashboard
                     ↑
               Airflow (orchestrator)
```

---

## What You Will Build (5 Steps)

| Step | What you build | Tool you learn |
|------|----------------|----------------|
| 1 | Docker environment (this file) | Docker / Docker Compose |
| 2 | Stock price producer | Kafka (producer) |
| 3 | Stream processing job | PySpark Structured Streaming |
| 4 | Pipeline orchestration | Apache Airflow |
| 5 | Live dashboard | Streamlit |

---

## Services & Ports

| Service | What it does | URL / Port |
|---------|-------------|------------|
| **Zookeeper** | Kafka's coordination service. Keeps track of which Kafka brokers are alive. You never talk to it directly. | `localhost:2181` |
| **Kafka** | The message broker. Your producer writes stock prices here; your PySpark job reads from here. | `localhost:9092` |
| **Kafka-UI** | Web dashboard to visually inspect Kafka topics and messages. Great for debugging. | http://localhost:8080 |
| **PostgreSQL** | Relational database. Stores both raw and processed stock prices. Airflow also uses it for its own metadata. | `localhost:5432` |
| **Airflow Webserver** | Web UI to monitor and trigger your DAGs (workflows). | http://localhost:8081 |
| **Airflow Scheduler** | Background process that watches your DAG files and triggers runs on schedule. No UI. | — |

---

## Folder Structure

```
stock-pipeline/
├── docker-compose.yml        ← All services defined here
├── .env                      ← All credentials (never commit this!)
│
├── ingestion/                ← STEP 2: Kafka producer
│   ├── producer.py           ← Fetches stock prices → publishes to Kafka
│   └── requirements.txt
│
├── processing/               ← STEP 3: PySpark job
│   ├── spark_job.py          ← Reads Kafka stream → enriches → writes to Postgres
│   └── requirements.txt
│
├── airflow/
│   ├── dags/                 ← STEP 4: Airflow DAGs
│   │   └── stock_pipeline_dag.py
│   ├── logs/                 ← Airflow writes run logs here
│   └── plugins/              ← Custom Airflow plugins (empty for now)
│
├── dashboard/                ← STEP 5: Streamlit app
│   ├── app.py                ← Reads Postgres → renders charts
│   └── requirements.txt
│
└── postgres/
    └── init/
        └── 01_create_tables.sql  ← Auto-runs on first Postgres start
```

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- At least **4 GB RAM** allocated to Docker (Airflow alone needs ~2 GB)
- Ports 8080, 8081, 5432, 9092, 2181 free on your machine

---

## Quick Start

### 1. Clone / enter the project directory

```bash
cd stock-pipeline
```

### 2. Create required Airflow log directory with correct permissions

```bash
mkdir -p airflow/logs airflow/plugins
echo -e "AIRFLOW_UID=$(id -u)" >> .env    # macOS/Linux only
```

### 3. Start all services

```bash
docker compose up -d
```

The **first run takes 3–5 minutes** because Docker must download images (~3 GB total).

### 4. Watch the startup progress

```bash
docker compose logs -f
```

Press `Ctrl+C` to stop watching logs (containers keep running).

### 5. Verify all containers are healthy

```bash
docker compose ps
```

You should see **State = running** (or **healthy**) for every service.

---

## Accessing Each Service

### Kafka-UI  →  http://localhost:8080
- Click **Topics** in the left sidebar
- You will see `stock-prices-raw` and `stock-prices-processed` appear once your producer runs
- Click a topic → **Messages** tab to watch events in real time

### Airflow  →  http://localhost:8081
- Login: **admin / admin123**
- You will see the `stock_pipeline` DAG listed (currently using placeholder tasks)
- Toggle the DAG **on** (blue) to enable scheduling

### PostgreSQL  →  `localhost:5432`
Connect with any SQL client (DBeaver, TablePlus, psql):
```
Host:     localhost
Port:     5432
Database: stockdb
User:     admin
Password: admin123
```
Or from terminal:
```bash
docker exec -it postgres psql -U admin -d stockdb
```

---

## Useful Commands

```bash
# Start everything in background
docker compose up -d

# Stop everything (data is preserved)
docker compose down

# Stop AND delete all data (fresh start)
docker compose down -v

# See logs for one service
docker compose logs -f kafka
docker compose logs -f airflow-webserver

# Restart a single service
docker compose restart kafka-ui

# Check resource usage
docker stats
```

---

## How the Data Flows (Big Picture)

```
[Yahoo Finance / Alpha Vantage API]
           │
           │  HTTP request every N seconds
           ▼
   ┌──────────────┐
   │ producer.py  │  (ingestion/)
   │  (Python)    │
   └──────┬───────┘
          │  JSON message: { symbol, price, volume, timestamp }
          ▼
   ┌──────────────┐
   │    Kafka     │  topic: stock-prices-raw
   │   (broker)   │
   └──────┬───────┘
          │  Kafka stream
          ▼
   ┌──────────────┐
   │  spark_job   │  (processing/)
   │  (PySpark)   │  calculates moving averages, flags anomalies
   └──────┬───────┘
          │
     ┌────┴────┐
     ▼         ▼
 Kafka topic  PostgreSQL
 (processed)  stock_prices_processed
              │
              ▼
        ┌──────────┐
        │  app.py  │  Streamlit dashboard
        │(dashboard│  shows live charts
        └──────────┘

Airflow sits above all of this and orchestrates when each step runs.
```

---

## Troubleshooting

| Problem | Fix |
|---------|-----|
| `airflow-init` keeps restarting | Wait — it runs once and exits. That's normal. |
| Airflow UI shows 503 | Wait 60–90 seconds for the webserver to fully start |
| Kafka health check failing | Zookeeper may still be starting; wait 30 s and retry |
| `port already in use` | Another app is using that port; run `lsof -i :PORT` to find it |
| Out of memory | Increase Docker Desktop RAM to at least 4 GB in Settings |

---

## Credentials Summary

| Service | Username | Password |
|---------|----------|----------|
| Airflow UI | admin | admin123 |
| PostgreSQL | admin | admin123 |
| Database name | — | stockdb |

> **Security note:** These credentials are for local learning only. Never use simple passwords or commit your `.env` file in a real project.
