#!/usr/bin/env bash
# Planted defect 4: pauses the demo's replication for longer than
# gate.max_age (30 s), then resumes it. Waiting shadow jobs are dropped as
# lag_exceeded_gate_window, and nothing should be confirmed.
#
#   scripts/pause-replication.sh [seconds]   # default 60
set -euo pipefail
seconds="${1:-60}"
compose=(docker compose -f "$(dirname "$0")/../deploy/compose/docker-compose.yml")
shadow_sql() { "${compose[@]}" exec -T shadow psql -X -q -U postgres -d ledger -c "$1"; }

shadow_sql "ALTER SUBSCRIPTION understudy_sub DISABLE"
echo "replication paused for ${seconds}s"
sleep "$seconds"
shadow_sql "ALTER SUBSCRIPTION understudy_sub ENABLE"
echo "replication resumed"
