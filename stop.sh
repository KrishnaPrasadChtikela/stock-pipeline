#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════
#  stop.sh — Cleanly shut down the stock pipeline
#
#  Usage:
#    bash stop.sh          # stop containers, keep all data
#    bash stop.sh --clean  # stop containers AND delete all data
# ═══════════════════════════════════════════════════════════════

set -euo pipefail

CYAN='\033[0;36m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
BOLD='\033[1m'; RESET='\033[0m'

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

echo ""
echo -e "${BOLD}${CYAN}▶ Stopping stock pipeline ...${RESET}"

# Kill local producer if running
if pgrep -f "producer.py" &>/dev/null; then
    pkill -f "producer.py" || true
    echo -e "${GREEN}  ✅  Producer stopped${RESET}"
fi

if [[ "${1:-}" == "--clean" ]]; then
    echo -e "${YELLOW}  ⚠  --clean: removing all volumes (data will be lost)${RESET}"
    docker compose down -v --remove-orphans
    echo -e "${GREEN}  ✅  All containers and data volumes removed${RESET}"
else
    docker compose down --remove-orphans
    echo -e "${GREEN}  ✅  All containers stopped (data preserved)${RESET}"
    echo -e "     To also delete data: ${BOLD}bash stop.sh --clean${RESET}"
fi

echo ""
echo -e "${GREEN}  Pipeline stopped. Run ${BOLD}bash start.sh${RESET}${GREEN} to restart.${RESET}"
echo ""
