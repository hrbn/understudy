#!/usr/bin/env bash
# Latency benchmark for the proxy (design item 86, goal G1).
#
# Starts a TLS primary with wal_level=logical (bench/docker-compose.yml),
# runs the proxy on the host with GOMEMLIMIT=512MiB, and runs two pgbench
# workloads directly and through the proxy, alternating, BENCH_RUNS times
# each. pgbench runs in a container on the host network, so the host needs
# only Docker, Go and openssl. Percentiles come from pgbench's
# per-transaction logs. The results table is written into
# docs/benchmarks.md between its markers.
#
# Settings: BENCH_RUNS (5), BENCH_DURATION seconds per run (120),
# BENCH_CLIENTS (16), BENCH_RATE transactions per second (2000),
# BENCH_PRIMARY_PORT (55432), BENCH_KEEP=1 keeps the work directory.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
runs=${BENCH_RUNS:-5}
duration=${BENCH_DURATION:-120}
clients=${BENCH_CLIENTS:-16}
rate=${BENCH_RATE:-2000}
primary_port=${BENCH_PRIMARY_PORT:-55432}
image=postgres:18
work=$(mktemp -d "${TMPDIR:-/tmp}/understudy-bench.XXXXXX")
export BENCH_WORK=$work BENCH_PRIMARY_PORT=$primary_port
compose=(docker compose -f "$repo/bench/docker-compose.yml")
proxy_pid=""

cleanup() {
	if [ -n "$proxy_pid" ]; then kill "$proxy_pid" 2>/dev/null || true; wait "$proxy_pid" 2>/dev/null || true; fi
	"${compose[@]}" down -v >/dev/null 2>&1 || true
	if [ "${BENCH_KEEP:-0}" != 1 ]; then rm -rf "$work"; else echo "work directory: $work"; fi
}
trap cleanup EXIT

free_port() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

# Pinning: on Linux with at least 8 cores, the proxy gets cores 0-1,
# pgbench 2-3 and the primary 4-7. Elsewhere nothing is pinned.
pin_proxy=() pin_client=() primary_cpus=""
if [ "$(uname -s)" = Linux ] && [ "$(nproc)" -ge 8 ]; then
	pin_proxy=(taskset -c 0-1) pin_client=(--cpuset-cpus 2-3) primary_cpus=4-7
fi

echo "== certificates"
mkdir -p "$work/certs" "$work/logs"
(
	cd "$work/certs"
	openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=understudy bench CA" \
		-keyout ca.key -out ca.crt 2>/dev/null
	openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout server.key -out server.csr 2>/dev/null
	printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' > san.ext
	openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 \
		-extfile san.ext -out server.crt 2>/dev/null
	chmod 600 server.key
	chmod 644 ca.crt server.crt
)

echo "== primary"
"${compose[@]}" up -d --wait
if [ -n "$primary_cpus" ]; then docker update --cpuset-cpus "$primary_cpus" "$("${compose[@]}" ps -q primary)" >/dev/null; fi

client() {
	docker run --rm --network host ${pin_client[@]+"${pin_client[@]}"} -e PGPASSWORD=bench \
		-v "$work:/work" -v "$repo/bench:/bench:ro" -w /work "$image" "$@"
}
dsn() { echo "host=localhost port=$1 dbname=bench user=postgres sslmode=verify-full sslrootcert=/work/certs/ca.crt"; }

echo "== data"
client pgbench --initialize --scale 10 --quiet "$(dsn "$primary_port")"
client psql "$(dsn "$primary_port")" -X -q -v ON_ERROR_STOP=1 -f /bench/schema.sql

echo "== proxy"
(cd "$repo" && go build -o "$work/understudy" ./cmd/understudy)
proxy_port=$(free_port)
admin_port=$(free_port)
placeholder="host=localhost port=$primary_port dbname=bench user=postgres"
cat > "$work/config.yaml" <<CONFIG
listen: 127.0.0.1:$proxy_port
admin_listen: 127.0.0.1:$admin_port
primary:
  address: localhost:$primary_port
  server_name: localhost
  ca_file: $work/certs/ca.crt
  cert_file: $work/certs/server.crt
  key_file: $work/certs/server.key
# Milestone 1 doesn't use these connections; the config requires them.
roles:
  recheck_dsn: "$placeholder"
  catalog_dsn: "$placeholder"
  shadow_dsn: "$placeholder"
  shadow_catalog_dsn: "$placeholder"
replication:
  publication: bench_pub
  subscription: bench_sub
CONFIG
GOMEMLIMIT=512MiB ${pin_proxy[@]+"${pin_proxy[@]}"} "$work/understudy" -config "$work/config.yaml" 2> "$work/proxy.log" &
proxy_pid=$!
for _ in $(seq 100); do
	if curl -sf "http://127.0.0.1:$admin_port/readyz" >/dev/null; then break; fi
	sleep 0.1
done
curl -sf "http://127.0.0.1:$admin_port/readyz" >/dev/null || { cat "$work/proxy.log"; exit 1; }

# run_workload <workload> <target> <run>
run_workload() {
	local workload=$1 target=$2 run=$3 port script
	port=$primary_port
	[ "$target" = proxy ] && port=$proxy_port
	case $workload in
		select) script=(--builtin select-only) ;;
		read-mix) script=(--file /bench/read-mix.sql) ;;
	esac
	client pgbench "${script[@]}" --protocol prepared --rate "$rate" --client "$clients" --jobs 4 \
		--time "$duration" --log --log-prefix "/work/logs/$workload.$target.$run" \
		"$(dsn "$port")" > "$work/logs/$workload.$target.$run.out" 2>&1
}

# percentiles <files...>: p50 p99 p99.9 of latency and p99 of schedule lag,
# in milliseconds. pgbench -l lines: client transaction latency_us script
# epoch epoch_us schedule_lag_us. Under --rate, pgbench's latency counts from
# the scheduled start (pgbench.c: latency = now - txn_scheduled), so it
# includes the schedule lag; the lag is subtracted to get the time from
# sending the transaction to its completion.
percentiles() {
	cat "$@" | awk '{ lag = (NF >= 7) ? $7 : 0; print $3 - lag, lag }' > "$work/latency.tmp"
	local count
	count=$(wc -l < "$work/latency.tmp")
	pick() { awk -v column="$1" '{print $column}' "$work/latency.tmp" | sort -n | awk -v n="$count" -v q="$2" \
		'BEGIN { rank = int(q * n); if (rank < q * n) rank++; if (rank < 1) rank = 1 } NR == rank { printf "%.3f", $1 / 1000; exit }'; }
	echo "$(pick 1 0.5) $(pick 1 0.99) $(pick 1 0.999) $(pick 2 0.99) $count"
}

echo "== runs: $runs x ${duration}s, $clients clients, $rate tps"
for run in $(seq "$runs"); do
	for workload in select read-mix; do
		for target in direct proxy; do
			echo "run $run $workload $target"
			run_workload "$workload" "$target" "$run"
		done
	done
done

echo "== results"
results=$work/results.md
{
	echo "| Workload | Target | Run | p50 ms | p99 ms | p99.9 ms | Schedule lag p99 ms | Transactions |"
	echo "| --- | --- | --- | --- | --- | --- | --- | --- |"
} > "$work/runs.md"
: > "$work/added.txt"
for workload in select read-mix; do
	for run in $(seq "$runs"); do
		read -r direct_p50 direct_p99 direct_p999 direct_lag direct_count < <(percentiles "$work"/logs/"$workload".direct."$run".*[0-9])
		read -r proxy_p50 proxy_p99 proxy_p999 proxy_lag proxy_count < <(percentiles "$work"/logs/"$workload".proxy."$run".*[0-9])
		echo "| $workload | direct | $run | $direct_p50 | $direct_p99 | $direct_p999 | $direct_lag | $direct_count |" >> "$work/runs.md"
		echo "| $workload | proxy | $run | $proxy_p50 | $proxy_p99 | $proxy_p999 | $proxy_lag | $proxy_count |" >> "$work/runs.md"
		awk -v w="$workload" -v a="$direct_p50" -v b="$proxy_p50" -v c="$direct_p99" -v d="$proxy_p99" -v e="$direct_p999" -v f="$proxy_p999" \
			'BEGIN { printf "%s %.3f %.3f %.3f\n", w, b - a, d - c, f - e }' >> "$work/added.txt"
	done
done
median() { sort -n | awk '{ value[NR] = $1 } END { if (NR % 2) printf "%.3f", value[(NR + 1) / 2]; else printf "%.3f", (value[NR / 2] + value[NR / 2 + 1]) / 2 }'; }
{
	echo "Run on $(date -u +%Y-%m-%d), $(uname -sm), $(getconf _NPROCESSORS_ONLN 2>/dev/null || nproc) CPUs, $(docker version --format 'Docker {{.Server.Version}}'), $(go version | awk '{print $3}'), $image."
	echo "$runs runs of ${duration} s per workload and target, $clients clients, ${rate} transactions per second, TLS on both legs."
	if [ -n "$primary_cpus" ]; then echo "Pinned: proxy on cores 0-1, pgbench on 2-3, primary on 4-7."; else echo "No CPU pinning."; fi
	echo
	echo "Added latency through the proxy: the median over the runs of (proxy minus direct)."
	echo
	echo "| Workload | Added p50 ms | Added p99 ms | Added p99.9 ms |"
	echo "| --- | --- | --- | --- |"
	for workload in select read-mix; do
		echo "| $workload | $(awk -v w="$workload" '$1 == w {print $2}' "$work/added.txt" | median) | $(awk -v w="$workload" '$1 == w {print $3}' "$work/added.txt" | median) | $(awk -v w="$workload" '$1 == w {print $4}' "$work/added.txt" | median) |"
	done
	echo
	echo "Each run:"
	echo
	cat "$work/runs.md"
} > "$results"
cat "$results"

target=$repo/docs/benchmarks.md
python3 - "$target" "$results" <<'PYTHON'
import sys
target, results = sys.argv[1], sys.argv[2]
document = open(target).read()
start, end = "<!-- bench-results:start -->", "<!-- bench-results:end -->"
before, rest = document.split(start, 1)
_, after = rest.split(end, 1)
open(target, "w").write(before + start + "\n" + open(results).read() + end + after)
PYTHON
echo "wrote $target"
