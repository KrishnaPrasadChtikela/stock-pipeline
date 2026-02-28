#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════
#  start.sh — Boot the full stock pipeline
#
#  Run this after setup.sh and after opening Docker Desktop:
#      bash start.sh
#
#  What it does:
#    1. Verifies Docker is running
#    2. Starts all 9 Docker containers (builds Streamlit image)
#    3. Waits for every service to become healthy
#    4. Starts the Kafka producer in a background terminal
#    5. Starts the PySpark streaming job in a background terminal
#    6. Prints every URL you need to open
# ═══════════════════════════════════════════════════════════════

set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
BLUE='\033[0;34m'; CYAN='\033[0;36m'; BOLD='\033[1m'; RESET='\033[0m'

ok()   { echo -e "${GREEN}  ✅  $1${RESET}"; }
info() { echo -e "${BLUE}  ℹ   $1${RESET}"; }
warn() { echo -e "${YELLOW}  ⚠   $1${RESET}"; }
step() { echo -e "\n${BOLD}${CYAN}▶ $1${RESET}"; }
fail() { echo -e "${RED}  ❌  $1${RESET}"; exit 1; }

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

# ── Activate venv if it exists ─────────────────────────────────
if [[ -f ".venv/bin/activate" ]]; then
    source .venv/bin/activate
fi

echo ""
echo -e "${BOLD}${CYAN}═══════════════════════════════════════════════════${RESET}"
echo -e "${BOLD}${CYAN}        Stock Pipeline — Starting Up               ${RESET}"
echo -e "${BOLD}${CYAN}═══════════════════════════════════════════════════${RESET}"

# ── Step 1: Verify Docker ──────────────────────────────────────
step "Checking Docker"
if ! command -v docker &>/dev/null; then
    fail "docker not found. Did you run setup.sh first?"
fi

# Wait up to 60 s for Docker daemon to be ready
echo "  Waiting for Docker daemon ..."
for i in $(seq 1 30); do
    if docker info &>/dev/null 2>&1; then
        ok "Docker is running ($(docker --version))"
        break
    fi
    if [[ $i -eq 30 ]]; then
        fail "Docker daemon not ready after 60s.\nOpen Docker Desktop from Applications first."
    fi
    sleep 2
done

# ── Step 2: Start all containers ──────────────────────────────
step "Starting Docker containers (first run downloads ~4 GB, takes 5-8 min)"
docker compose up -d --build
ok "docker compose up complete"

# ── Step 3: Wait for health checks ────────────────────────────
step "Waiting for services to become healthy"

wait_healthy() {
    local name=$1
    local max_wait=${2:-120}
    local elapsed=0
    echo -n "  Waiting for $name "
    while true; do
        local status
        status=$(docker inspect --format='{{.State.Health.Status}}' "$name" 2>/dev/null || echo "missing")
        if [[ "$status" == "healthy" ]]; then
            echo -e " ${GREEN}healthy${RESET}"
            return 0
        fi
        if [[ "$status" == "missing" ]]; then
            # Container has no healthcheck — just check it's running
            local running
            running=$(docker inspect --format='{{.State.Running}}' "$name" 2>/dev/null || echo "false")
            if [[ "$running" == "true" ]]; then
                echo -e " ${GREEN}running${RESET}"
                return 0
            fi
        fi
        if [[ $elapsed -ge $max_wait ]]; then
            echo -e " ${RED}timed out${RESET}"
            warn "Check logs: docker compose logs $name"
            return 1
        fi
        echo -n "."
        sleep 3
        elapsed=$((elapsed + 3))
    done
}

wait_healthy "zookeeper"      60
wait_healthy "kafka"         120
wait_healthy "kafka-ui"       60
wait_healthy "postgres"       60

# airflow-init exits 0 when done — wait for it to finish
echo -n "  Waiting for airflow-init "
for i in $(seq 1 60); do
    status=$(docker inspect --format='{{.State.Status}}' airflow-init 2>/dev/null || echo "missing")
    exit_code=$(docker inspect --format='{{.State.ExitCode}}' airflow-init 2>/dev/null || echo "1")
    if [[ "$status" == "exited" && "$exit_code" == "0" ]]; then
        echo -e " ${GREEN}done${RESET}"
        break
    fi
    if [[ $i -eq 60 ]]; then
        echo -e " ${RED}still running — check: docker compose logs airflow-init${RESET}"
        break
    fi
    echo -n "."
    sleep 3
done

wait_healthy "airflow-webserver" 180
wait_healthy "spark-master"       60
wait_healthy "streamlit"          90

ok "All services are up"

# ── Step 4: Start the Kafka producer ──────────────────────────
step "Starting Kafka producer"
if pgrep -f "producer.py" &>/dev/null; then
    ok "Producer already running"
else
    # Open a new Terminal window running the producer
    osascript -e "
        tell application \"Terminal\"
            activate
            do script \"cd '$PROJECT_DIR' && source .venv/bin/activate && echo '=== KAFKA PRODUCER ===' && python ingestion/producer.py\"
        end tell
    " &>/dev/null || true
    sleep 1
    ok "Producer started in new Terminal window"
fi

# ── Step 5: Start the PySpark job ─────────────────────────────
step "Starting PySpark streaming job (inside Docker)"
if docker exec spark-master bash -c "pgrep -f spark_job.py" &>/dev/null 2>&1; then
    ok "Spark job already running inside spark-master"
else
    # Install psycopg2 in Spark container (needed by spark_job.py)
    docker exec spark-master pip install psycopg2-binary --quiet 2>/dev/null || true

    # Launch spark-submit in the background inside the container
    # Logs go to /tmp/spark_job.log inside the container
    docker exec -d \
        -e KAFKA_BROKERS=kafka:29092 \
        -e POSTGRES_HOST=postgres \
        -e POSTGRES_PORT=5432 \
        -e POSTGRES_DB=stockdb \
        -e POSTGRES_USER=admin \
        -e POSTGRES_PASSWORD=admin123 \
        spark-master \
        bash -c "
            spark-submit \
                --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3 \
                --conf spark.sql.shuffle.partitions=4 \
                /opt/spark-jobs/spark_job.py \
            > /tmp/spark_job.log 2>&1
        "
    sleep 3
    ok "Spark streaming job submitted (logs: docker exec spark-master tail -f /tmp/spark_job.log)"
fi

# ── Step 6: Print the dashboard URLs ──────────────────────────
echo ""
echo -e "${BOLD}${GREEN}═══════════════════════════════════════════════════${RESET}"
echo -e "${BOLD}${GREEN}   Everything is running! Open these in your browser:${RESET}"
echo -e "${BOLD}${GREEN}═══════════════════════════════════════════════════${RESET}"
echo ""
echo -e "  📊  ${BOLD}Trading Dashboard${RESET}    →  ${CYAN}http://localhost:8501${RESET}"
echo -e "  🔀  ${BOLD}Kafka-UI${RESET}             →  ${CYAN}http://localhost:8080${RESET}"
echo -e "  🌀  ${BOLD}Airflow${RESET}              →  ${CYAN}http://localhost:8081${RESET}  (admin / admin123)"
echo -e "  ⚡  ${BOLD}Spark UI${RESET}             →  ${CYAN}http://localhost:8082${RESET}"
echo ""
echo -e "  ${BOLD}Useful commands:${RESET}"
echo -e "  docker compose ps                          # check container health"
echo -e "  docker compose logs -f kafka               # Kafka logs"
echo -e "  docker compose logs -f airflow-webserver   # Airflow logs"
echo -e "  docker exec spark-master tail -f /tmp/spark_job.log  # Spark logs"
echo -e "  python processing/verify_output.py         # check DB row counts"
echo -e "  bash stop.sh                               # shut everything down"
echo ""
echo -e "  ${YELLOW}⚠  Data appears on the dashboard only during US market hours${RESET}"
echo -e "  ${YELLOW}   Mon–Fri 9:30–16:00 ET (14:30–21:00 UTC)${RESET}"
echo ""
