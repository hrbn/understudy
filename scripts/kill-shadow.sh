#!/usr/bin/env bash
# Kills the demo's shadow, waits, and starts it again. Clients of the proxy
# should see no errors, and the breaker should trip and then recover.
#
#   scripts/kill-shadow.sh [seconds]   # default 30
set -euo pipefail
seconds="${1:-30}"
compose=(docker compose -f "$(dirname "$0")/../deploy/compose/docker-compose.yml")
"${compose[@]}" kill shadow
echo "shadow killed for ${seconds}s"
sleep "$seconds"
"${compose[@]}" start shadow
echo "shadow started"
