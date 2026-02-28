#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════
#  setup.sh — Install EVERYTHING needed for the stock pipeline
#
#  Run once after cloning the repo:
#      bash setup.sh
#
#  What this installs:
#    1. Docker Desktop  (containers for Kafka, Airflow, Postgres, Spark UI)
#    2. Apache Spark    (spark-submit for the PySpark job)
#    3. Python 3.11     (newer than the macOS system Python 3.9)
#    4. Python venv     (.venv at project root)
#    5. All Python packages (producer, spark job, dashboard, verifier)
# ═══════════════════════════════════════════════════════════════

set -euo pipefail

# ── Colours ───────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
BLUE='\033[0;34m'; BOLD='\033[1m'; RESET='\033[0m'

ok()   { echo -e "${GREEN}  ✅  $1${RESET}"; }
info() { echo -e "${BLUE}  ℹ   $1${RESET}"; }
warn() { echo -e "${YELLOW}  ⚠   $1${RESET}"; }
step() { echo -e "\n${BOLD}${BLUE}▶ $1${RESET}"; }
fail() { echo -e "${RED}  ❌  $1${RESET}"; exit 1; }

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo ""
echo -e "${BOLD}═══════════════════════════════════════════════════${RESET}"
echo -e "${BOLD}   Stock Pipeline — Full Setup (Apple Silicon Mac)  ${RESET}"
echo -e "${BOLD}═══════════════════════════════════════════════════${RESET}"
echo ""

# ── Verify Homebrew ────────────────────────────────────────────
step "Checking Homebrew"
if ! command -v brew &>/dev/null; then
    fail "Homebrew not found. Install it first: https://brew.sh"
fi
ok "Homebrew $(brew --version | head -1)"

# ── 1. Docker Desktop ─────────────────────────────────────────
step "Installing Docker Desktop"
if command -v docker &>/dev/null; then
    ok "Docker already installed: $(docker --version)"
else
    # Pre-create the cli-plugins dir so brew cask doesn't need a
    # sudo prompt mid-install (fails in non-interactive scripts).
    sudo mkdir -p /usr/local/cli-plugins && sudo chmod 755 /usr/local/cli-plugins
    info "Downloading Docker Desktop for Apple Silicon (~600 MB) ..."
    brew install --cask docker
    ok "Docker Desktop installed"
    warn "You must OPEN Docker Desktop manually before running start.sh"
    warn "Find it in Applications and click it once to start the engine."
fi

# ── 2. Apache Spark ───────────────────────────────────────────
step "Installing Apache Spark"
if command -v spark-submit &>/dev/null; then
    ok "Spark already installed: $(spark-submit --version 2>&1 | head -1)"
else
    info "Installing Apache Spark via Homebrew ..."
    brew install apache-spark
    ok "Apache Spark installed"
fi

# Verify spark-submit is on PATH
if ! command -v spark-submit &>/dev/null; then
    # Homebrew installs to /opt/homebrew on Apple Silicon
    SPARK_PATH="/opt/homebrew/bin"
    warn "spark-submit not on PATH. Adding /opt/homebrew/bin to ~/.zshrc"
    echo 'export PATH="/opt/homebrew/bin:$PATH"' >> "$HOME/.zshrc"
    export PATH="/opt/homebrew/bin:$PATH"
fi

# ── 3. Python 3.11 ────────────────────────────────────────────
step "Installing Python 3.11"
if /opt/homebrew/bin/python3.11 --version &>/dev/null 2>&1; then
    ok "Python 3.11 already installed: $(/opt/homebrew/bin/python3.11 --version)"
elif /usr/local/bin/python3.11 --version &>/dev/null 2>&1; then
    ok "Python 3.11 already installed"
else
    info "Installing Python 3.11 via Homebrew ..."
    brew install python@3.11
    ok "Python 3.11 installed"
fi

# Find python3.11
PYTHON=""
for p in /opt/homebrew/bin/python3.11 /usr/local/bin/python3.11 python3.11; do
    if command -v "$p" &>/dev/null; then
        PYTHON="$p"
        break
    fi
done

if [[ -z "$PYTHON" ]]; then
    warn "python3.11 not found on PATH — falling back to system python3"
    PYTHON="python3"
fi
ok "Using Python: $PYTHON ($($PYTHON --version))"

# ── 4. Create virtual environment ─────────────────────────────
step "Creating Python virtual environment (.venv)"
cd "$PROJECT_DIR"

if [[ -d ".venv" ]]; then
    ok ".venv already exists — skipping creation"
else
    "$PYTHON" -m venv .venv
    ok "Virtual environment created at $PROJECT_DIR/.venv"
fi

# Activate the venv for the rest of this script
# shellcheck disable=SC1091
source "$PROJECT_DIR/.venv/bin/activate"
ok "Virtual environment activated"

# ── 5. Upgrade pip ────────────────────────────────────────────
step "Upgrading pip"
pip install --upgrade pip --quiet
ok "pip upgraded to $(pip --version | awk '{print $2}')"

# ── 6. Install all Python packages ────────────────────────────
step "Installing Python packages (this takes 2-4 minutes)"

pip install --quiet \
    "kafka-python==2.0.2" \
    "yfinance==0.2.36" \
    "pyspark==3.5.0" \
    "psycopg2-binary==2.9.9" \
    "pandas==2.2.0" \
    "numpy==1.26.4" \
    "streamlit==1.31.0" \
    "streamlit-autorefresh==1.0.1" \
    "plotly==5.19.0" \
    "tabulate==0.9.0" \
    "python-dotenv==1.0.1"

ok "All Python packages installed"

# ── 7. Add AIRFLOW_UID to .env ────────────────────────────────
step "Configuring .env"
if grep -q "^AIRFLOW_UID=" "$PROJECT_DIR/.env" 2>/dev/null; then
    ok "AIRFLOW_UID already set in .env"
else
    echo "AIRFLOW_UID=$(id -u)" >> "$PROJECT_DIR/.env"
    ok "AIRFLOW_UID=$(id -u) added to .env"
fi

# ── 8. Create Airflow log/plugin dirs ────────────────────────
step "Creating Airflow runtime directories"
mkdir -p "$PROJECT_DIR/airflow/logs" "$PROJECT_DIR/airflow/plugins"
ok "airflow/logs and airflow/plugins ready"

# ── Done ──────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}${GREEN}═══════════════════════════════════════════════════${RESET}"
echo -e "${BOLD}${GREEN}   Setup complete!${RESET}"
echo -e "${BOLD}${GREEN}═══════════════════════════════════════════════════${RESET}"
echo ""
echo -e "  ${BOLD}Next steps:${RESET}"
echo ""
echo -e "  1. Open ${BOLD}Docker Desktop${RESET} from your Applications folder"
echo -e "     Wait for the whale icon in the menu bar to stop animating."
echo ""
echo -e "  2. In Docker Desktop → Settings → Resources → Memory"
echo -e "     Set to ${BOLD}6 GB${RESET} (Airflow needs it) → Apply & Restart"
echo ""
echo -e "  3. Then run:"
echo -e "     ${BOLD}bash start.sh${RESET}"
echo ""
echo -e "  ${YELLOW}⚠  Activate the venv in every new terminal:${RESET}"
echo -e "     ${BOLD}source .venv/bin/activate${RESET}"
echo ""
