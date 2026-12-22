#!/usr/bin/env bash
# Runs pgbench through the proxy in each query mode. Usage: pgbench.sh <dsn>
# Fails if pgbench exits non-zero or reports a failed transaction.
set -euo pipefail

dsn="$1"
pgbench --initialize --scale 1 --quiet "$dsn"
for mode in simple extended prepared; do
	echo "== pgbench -M $mode"
	output=$(pgbench --protocol "$mode" --client 4 --jobs 2 --time 10 "$dsn" 2>&1)
	echo "$output"
	failed=$(echo "$output" | sed -n 's/^number of failed transactions: \([0-9]*\).*/\1/p')
	if [ "${failed:-0}" != 0 ]; then
		echo "pgbench -M $mode: $failed failed transactions" >&2
		exit 1
	fi
done
