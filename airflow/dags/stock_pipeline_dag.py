"""
╔══════════════════════════════════════════════════════════════╗
║  STEP 4 — Airflow DAG: Stock Pipeline Orchestration          ║
║                                                              ║
║  What this DAG does:                                         ║
║    Runs Monday–Friday during US market hours (9:30–16:00 ET) ║
║    to orchestrate the full pipeline.                         ║
║                                                              ║
║  Task flow:                                                  ║
║    check_market_open                                         ║
║         │                                                    ║
║    check_kafka_health                                        ║
║         │                                                    ║
║    check_postgres_health                                     ║
║         │                                                    ║
║    start_producer  (BashOperator — runs producer.py)         ║
║         │                                                    ║
║    start_spark_job (BashOperator — runs spark_job.py)        ║
║         │                                                    ║
║    validate_data   (PythonOperator — checks row counts)      ║
║         │                                                    ║
║    log_pipeline_summary                                      ║
║                                                              ║
║  Airflow concepts shown here:                                ║
║    • DAG           — directed acyclic graph of tasks         ║
║    • Operator      — the building block of a task            ║
║    • BashOperator  — runs a shell command                    ║
║    • PythonOperator— runs a Python function                  ║
║    • ShortCircuit  — skip downstream tasks on condition      ║
║    • XCom          — pass data between tasks                 ║
║    • task_id       — unique name within the DAG              ║
╚══════════════════════════════════════════════════════════════╝
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

log = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────
#  DATABASE CONNECTION DETAILS
#  Inside Docker, 'postgres' resolves to the postgres container.
# ─────────────────────────────────────────────────────────────
PG_CONN = {
    "host":     "postgres",
    "port":     5432,
    "dbname":   "stockdb",
    "user":     "admin",
    "password": "admin123",
}

# ─────────────────────────────────────────────────────────────
#  DEFAULT ARGS  — applied to every task in this DAG
# ─────────────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner":            "stock-pipeline",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=1),
}


# ─────────────────────────────────────────────────────────────
#  TASK FUNCTIONS
# ─────────────────────────────────────────────────────────────

def is_market_open(**context) -> bool:
    """
    ShortCircuitOperator: returns True only during US market hours
    (Mon–Fri, 14:30–21:00 UTC  ≡  9:30–16:00 ET).

    If the market is closed the entire downstream pipeline is skipped.
    This prevents the producer from sending stale data during off-hours.
    """
    now = datetime.utcnow()
    is_weekday = now.weekday() < 5           # 0=Mon … 4=Fri
    # US Eastern market hours in UTC
    market_open  = now.replace(hour=14, minute=30, second=0)
    market_close = now.replace(hour=21, minute=0,  second=0)
    in_hours = market_open <= now <= market_close

    if is_weekday and in_hours:
        log.info("Market is OPEN. Pipeline will run.")
        return True
    else:
        log.info(
            "Market is CLOSED (weekday=%s, UTC time=%s). Skipping pipeline.",
            is_weekday, now.strftime("%H:%M"),
        )
        return False


def check_kafka(**context) -> None:
    """
    Verify Kafka is reachable by importing the client and listing topics.
    Raises an exception (fails the task) if Kafka is down.
    """
    from kafka import KafkaAdminClient
    from kafka.errors import NoBrokersAvailable

    try:
        admin = KafkaAdminClient(
            bootstrap_servers="kafka:29092",
            request_timeout_ms=5000,
        )
        topics = admin.list_topics()
        admin.close()
        log.info("Kafka is healthy.  Topics: %s", topics)
    except NoBrokersAvailable as exc:
        raise RuntimeError("Kafka is unreachable: " + str(exc)) from exc


def check_postgres(**context) -> None:
    """
    Verify PostgreSQL accepts connections and required tables exist.
    """
    conn = psycopg2.connect(**PG_CONN)
    cur = conn.cursor()
    cur.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema='public' ORDER BY table_name"
    )
    tables = [row[0] for row in cur.fetchall()]
    cur.close()
    conn.close()
    log.info("PostgreSQL is healthy.  Tables: %s", tables)
    if "stock_prices_raw" not in tables or "stock_prices_processed" not in tables:
        raise RuntimeError("Required tables missing — was the init SQL run?")


def validate_data(**context) -> None:
    """
    After the producer and Spark job have run, check that rows were
    actually written to PostgreSQL for today's date.

    Pushes a summary dict to XCom so the next task can log it.
    XCom (cross-communication) is Airflow's way of passing small
    pieces of data between tasks.
    """
    conn = psycopg2.connect(**PG_CONN)
    cur = conn.cursor()

    cur.execute(
        "SELECT COUNT(*) FROM stock_prices_raw "
        "WHERE bar_time::date = CURRENT_DATE"
    )
    raw_count = cur.fetchone()[0]

    cur.execute(
        "SELECT COUNT(*) FROM stock_prices_processed "
        "WHERE bar_time::date = CURRENT_DATE"
    )
    processed_count = cur.fetchone()[0]

    cur.execute(
        "SELECT symbol, COUNT(*) as bars "
        "FROM stock_prices_raw "
        "WHERE bar_time::date = CURRENT_DATE "
        "GROUP BY symbol ORDER BY symbol"
    )
    per_symbol = {row[0]: row[1] for row in cur.fetchall()}

    cur.close()
    conn.close()

    summary = {
        "raw_rows":       raw_count,
        "processed_rows": processed_count,
        "per_symbol":     per_symbol,
        "validated_at":   datetime.utcnow().isoformat(),
    }

    log.info("Validation summary: %s", summary)

    # Push to XCom so log_pipeline_summary can read it
    context["ti"].xcom_push(key="summary", value=summary)

    # Fail the task if no data was written at all
    if raw_count == 0:
        raise ValueError(
            "No raw rows found for today.  "
            "Check that the producer is running and Kafka is healthy."
        )


def log_summary(**context) -> None:
    """
    Pull the validation summary from XCom and log it clearly.
    In a real setup you could email/Slack this summary instead.
    """
    summary = context["ti"].xcom_pull(task_ids="validate_data", key="summary")
    if not summary:
        log.warning("No summary found in XCom.")
        return

    log.info("═" * 50)
    log.info("  PIPELINE SUMMARY — %s", summary.get("validated_at", ""))
    log.info("  Raw bars today:       %d", summary.get("raw_rows", 0))
    log.info("  Processed bars today: %d", summary.get("processed_rows", 0))
    log.info("  Per symbol:")
    for symbol, count in summary.get("per_symbol", {}).items():
        log.info("    %-8s %d bars", symbol, count)
    log.info("═" * 50)


# ─────────────────────────────────────────────────────────────
#  DAG DEFINITION
# ─────────────────────────────────────────────────────────────
with DAG(
    dag_id="stock_pipeline",
    description="Intraday stock data pipeline: Kafka → PySpark → PostgreSQL",
    default_args=DEFAULT_ARGS,
    # Run every 30 minutes Mon–Fri to restart the producer if it stops
    schedule="*/30 * * * 1-5",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["stock", "kafka", "spark", "intraday"],
    doc_md="""
## Stock Pipeline DAG

Orchestrates the full intraday stock data pipeline.

**Flow:** Check market open → health checks → start producer → start Spark → validate → summarise

**Dashboard:** http://localhost:8501
    """,
) as dag:

    # ── Task 1: only proceed if US market is open ──────────────
    check_market = ShortCircuitOperator(
        task_id="check_market_open",
        python_callable=is_market_open,
        doc_md="Skip the entire pipeline if the US market is closed.",
    )

    # ── Task 2: Kafka health ───────────────────────────────────
    kafka_health = PythonOperator(
        task_id="check_kafka_health",
        python_callable=check_kafka,
        doc_md="Verify Kafka broker is reachable and responding.",
    )

    # ── Task 3: PostgreSQL health ──────────────────────────────
    pg_health = PythonOperator(
        task_id="check_postgres_health",
        python_callable=check_postgres,
        doc_md="Verify PostgreSQL is up and required tables exist.",
    )

    # ── Task 4: Run Kafka producer for 25 minutes ──────────────
    # timeout=1800s means Airflow will kill it after 25 min even if
    # it's still running, so the next DAG run gets a fresh process.
    run_producer = BashOperator(
        task_id="start_producer",
        bash_command=(
            "timeout 1500 python /opt/airflow/dags/../../../ingestion/producer.py "
            "|| true"   # exit code 124 (timeout) is expected — treat as success
        ),
        doc_md="Run the Kafka producer for 25 minutes to ingest stock prices.",
        execution_timeout=timedelta(minutes=27),
    )

    # ── Task 5: Run Spark job for 25 minutes ──────────────────
    # Uses 'docker exec' to run spark-submit inside the spark-master
    # container. The Docker socket is mounted in the Airflow containers
    # so this command works from inside the Airflow container.
    run_spark = BashOperator(
        task_id="start_spark_job",
        bash_command=(
            "timeout 1500 docker exec "
            "-e KAFKA_BROKERS=kafka:29092 "
            "-e POSTGRES_HOST=postgres "
            "-e POSTGRES_PORT=5432 "
            "-e POSTGRES_DB=stockdb "
            "-e POSTGRES_USER=admin "
            "-e POSTGRES_PASSWORD=admin123 "
            "spark-master "
            "spark-submit "
            "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.postgresql:postgresql:42.7.3 "
            "--conf spark.sql.shuffle.partitions=4 "
            "/opt/spark-jobs/spark_job.py "
            "|| true"
        ),
        doc_md="Run the PySpark streaming job inside the spark-master container.",
        execution_timeout=timedelta(minutes=27),
    )

    # ── Task 6: Validate rows were written ────────────────────
    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
        doc_md="Check that rows were written to PostgreSQL for today.",
    )

    # ── Task 7: Log summary ───────────────────────────────────
    summary = PythonOperator(
        task_id="log_pipeline_summary",
        python_callable=log_summary,
        doc_md="Log bar counts per symbol. Extend this to send Slack/email alerts.",
    )

    # ── Wire the dependencies ─────────────────────────────────
    #   check_market → kafka_health → pg_health → run_producer
    #                                           → run_spark
    #                                                  → validate → summary
    check_market >> kafka_health >> pg_health >> [run_producer, run_spark]
    [run_producer, run_spark] >> validate >> summary
