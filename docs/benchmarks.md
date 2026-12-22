# Benchmarks

## Latency added by the proxy (milestone 1)

Goal G1 is about the latency the proxy adds to client queries. This
benchmark measures it for the relay alone: milestone 1 has no shadow, but
the session still observes every message, tracks statements and
transactions, and hashes every result row, as it will when it shadows reads.

### Method

[`bench/run.sh`](../bench/run.sh) does the following:

- Starts a Postgres 18 primary with TLS and `wal_level = logical`
  ([`bench/docker-compose.yml`](../bench/docker-compose.yml)).
- Builds the proxy and runs it on the host with `GOMEMLIMIT=512MiB`.
- Loads `pgbench -i -s 10` and [`bench/schema.sql`](../bench/schema.sql)
  (`bench_read`, 100,000 rows of 10 columns).
- Runs two workloads at a fixed rate of 2,000 transactions per second with
  16 clients, `-M prepared`, for 120 s per run, 5 times each, alternating
  direct and through-proxy runs:
  - `select`: pgbench's built-in select-only script, one row by key
  - `read-mix`: [`bench/read-mix.sql`](../bench/read-mix.sql), 100
    consecutive rows by key
- Uses TLS on both legs: pgbench to the proxy and the proxy to the primary.
- Computes p50, p99 and p99.9 from pgbench's per-transaction log (`-l`),
  because pgbench doesn't print percentiles. Under `--rate`, pgbench logs
  latency from each transaction's scheduled start, so it includes schedule
  lag, the time a transaction waited because the client was behind the rate
  (`latency = now - txn_scheduled` in `pgbench.c`). The script subtracts the
  lag, so the percentiles cover the time from sending a transaction to its
  completion, and reports the lag separately. High lag means the client
  machine was the limit.
- On Linux with 8 or more cores, pins the proxy to cores 0-1, pgbench to
  2-3 and the primary to 4-7.

Added latency is the median, over the 5 pairs of runs, of the
through-proxy percentile minus the direct one. G1 is judged on these
medians.

### Results

<!-- bench-results:start -->
Run on 2026-12-22, Darwin arm64, 18 CPUs, Docker 29.8.2, go1.27.5, postgres:18.
5 runs of 120 s per workload and target, 16 clients, 2000 transactions per second, TLS on both legs.
No CPU pinning.

Added latency through the proxy: the median over the runs of (proxy minus direct).

| Workload | Added p50 ms | Added p99 ms | Added p99.9 ms |
| --- | --- | --- | --- |
| select | 0.392 | 1.123 | 2.390 |
| read-mix | 0.388 | 1.431 | 2.421 |

Each run:

| Workload | Target | Run | p50 ms | p99 ms | p99.9 ms | Schedule lag p99 ms | Transactions |
| --- | --- | --- | --- | --- | --- | --- | --- |
| select | direct | 1 | 0.227 | 0.632 | 1.485 | 3.323 | 240456 |
| select | proxy | 1 | 0.619 | 1.684 | 4.811 | 3.151 | 239611 |
| select | direct | 2 | 0.242 | 0.616 | 1.256 | 3.515 | 239937 |
| select | proxy | 2 | 0.679 | 2.043 | 4.466 | 3.689 | 240023 |
| select | direct | 3 | 0.235 | 0.702 | 1.949 | 3.847 | 240671 |
| select | proxy | 3 | 0.547 | 1.825 | 4.339 | 3.646 | 239949 |
| select | direct | 4 | 0.231 | 0.656 | 1.584 | 3.819 | 240396 |
| select | proxy | 4 | 0.482 | 1.780 | 3.362 | 3.577 | 239081 |
| select | direct | 5 | 0.234 | 0.677 | 1.707 | 3.860 | 239819 |
| select | proxy | 5 | 0.652 | 1.753 | 3.927 | 3.671 | 240347 |
| read-mix | direct | 1 | 0.436 | 1.123 | 2.076 | 3.303 | 240169 |
| read-mix | proxy | 1 | 0.824 | 2.413 | 3.802 | 3.257 | 240103 |
| read-mix | direct | 2 | 0.443 | 1.159 | 1.907 | 3.843 | 240142 |
| read-mix | proxy | 2 | 0.860 | 2.736 | 6.138 | 3.770 | 239434 |
| read-mix | direct | 3 | 0.430 | 1.177 | 1.994 | 3.815 | 240699 |
| read-mix | proxy | 3 | 0.816 | 2.608 | 4.423 | 3.785 | 239799 |
| read-mix | direct | 4 | 0.209 | 0.947 | 1.632 | 3.478 | 239970 |
| read-mix | proxy | 4 | 0.451 | 1.255 | 2.572 | 3.189 | 240104 |
| read-mix | direct | 5 | 0.432 | 1.032 | 1.931 | 3.850 | 239614 |
| read-mix | proxy | 5 | 0.874 | 2.536 | 4.352 | 3.754 | 239477 |
<!-- bench-results:end -->

### Reading the results

The milestone 1 baseline is above G1's target of 1 ms added p99, for both workloads. G1 is judged on the milestone 3 re-run, and this baseline puts the target at risk.

The added latency includes more than the proxy's own work. The run was on macOS, where Docker containers run in a Linux VM. pgbench and the primary ran in the VM and the proxy on the macOS host, so every transaction went from the VM to the host and back through Docker's port forwarding, and a proxied one also passed through an extra loopback connection on the host. The proxy runs a second TLS session per connection, so each message is decrypted and encrypted once more than on a direct connection. The run doesn't separate these costs from framing, observing and hashing.

Before milestone 3, the benchmark should be repeated on Linux with pinned cores, and the proxy's share measured directly: its `understudy_forward_delay_seconds` histogram records the time each message spends in the proxy, and a CPU profile from `/debug/pprof/profile` during a run shows where that time goes.
