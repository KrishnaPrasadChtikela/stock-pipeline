#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────
#  spark_submit.sh — submit the PySpark streaming job
#
#  Usage:
#    bash processing/spark_submit.sh           # local (default)
#    bash processing/spark_submit.sh local     # local (Java + spark-submit on PATH)
#    bash processing/spark_submit.sh docker    # inside Docker Spark container
#
#  Prerequisites for LOCAL mode:
#    1. Java 11 or 17  →  brew install openjdk@17
#    2. Apache Spark   →  brew install apache-spark
#    3. Python deps    →  pip install -r processing/requirements.txt
#
#  Prerequisites for DOCKER mode:
#    1. docker compose up -d   (spark-master container must be running)
# ─────────────────────────────────────────────────────────────────

set -euo pipefail

MODE="${1:-local}"

# Maven packages Spark needs at runtime
PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.3"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JOB="$SCRIPT_DIR/spark_job.py"

# ─────────────────────────────────────────────────────────────────
#  LOCAL mode — runs on your Mac/PC, connects to Docker containers
# ─────────────────────────────────────────────────────────────────
run_local() {
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  Submitting Spark job (LOCAL mode)"
    echo "  Kafka:      localhost:9092"
    echo "  PostgreSQL: localhost:5432"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

    # Verify spark-submit is available
    if ! command -v spark-submit &>/dev/null; then
        echo ""
        echo "ERROR: spark-submit not found."
        echo ""
        echo "Install with:"
        echo "  brew install apache-spark    # macOS"
        echo "  sudo apt-get install spark   # Ubuntu"
        echo ""
        echo "Or use Docker mode instead:"
        echo "  bash processing/spark_submit.sh docker"
        exit 1
    fi

    spark-submit \
        --master "local[2]" \
        --packages "$PACKAGES" \
        --conf "spark.sql.shuffle.partitions=4" \
        --conf "spark.driver.extraJavaOptions=-Dlog4j.rootCategory=WARN,console" \
        "$JOB"
}

# ─────────────────────────────────────────────────────────────────
#  DOCKER mode — runs inside the spark-master container
#  Uses internal Docker network (kafka:29092, postgres:5432)
# ─────────────────────────────────────────────────────────────────
run_docker() {
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  Submitting Spark job (DOCKER mode)"
    echo "  Kafka:      kafka:29092"
    echo "  PostgreSQL: postgres:5432"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

    # Verify the spark-master container is running
    if ! docker inspect spark-master --format '{{.State.Status}}' 2>/dev/null | grep -q "running"; then
        echo ""
        echo "ERROR: spark-master container is not running."
        echo "Start it with:  docker compose up -d"
        exit 1
    fi

    # Install psycopg2 inside the container if not present
    docker exec spark-master pip install psycopg2-binary --quiet 2>/dev/null || true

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
            --packages "$PACKAGES" \
            --conf "spark.sql.shuffle.partitions=4" \
            --conf "spark.driver.extraJavaOptions=-Dlog4j.rootCategory=WARN,console" \
            /opt/spark-jobs/spark_job.py
}

# ─────────────────────────────────────────────────────────────────
#  DISPATCH
# ─────────────────────────────────────────────────────────────────
case "$MODE" in
    local)  run_local  ;;
    docker) run_docker ;;
    *)
        echo "Unknown mode: $MODE"
        echo "Usage: bash spark_submit.sh [local|docker]"
        exit 1
        ;;
esac
