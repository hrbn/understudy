# Results

Measurements from the longer test runs, with the date and build each was taken on and the command that repeats it. All ran on one machine: Darwin arm64, 18 CPUs, Docker, with every database in a container on the same host. A result measured on an older build hasn't been repeated since; the newer changes are covered only by the shorter runs in CI.

The milestone 0 recheck measurements are in [docs/milestone-0/data](milestone-0/data).

## No false alarms on an identical shadow

`make it-aa-full` runs `TestAAReplica` in [test/integration/demo_test.go](../test/integration/demo_test.go) with a shadow on the primary's version and schema, the load generator at its defaults (writes at 70 a second), and a stop after 1 million shadowed reads.

Measured 2026-12-23 during milestone 3, Postgres 18 to 18, 7,700 s:

| Statements seen | Shadowed | Skipped as `own_write` | First-pass differences | Not reproduced | Confirmed | Unverified fraction | Verdict |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 2,229,905 | 1,000,101 | 230,473 | 61 | 61 | 0 | 0 | `pass` |

Nothing was dropped. If confirmations were independent trials, 0 in 1 million would put the false alarm rate below about 3 per million at 95% confidence. Reads of one shape at nearby times aren't independent, so the real bound is weaker.

This run came before the second confirming reread (commit 216d7e7, 2026-12-24) and the other review fixes. CI runs the same test at 50,000 shadowed reads on every pull request.

## Load the rechecks put on the primary

`TestPrimaryLoad` in [test/integration/demo_test.go](../test/integration/demo_test.go) runs 10 minutes at 2,000 queries a second on the planted-defect schema and reads `pg_stat_statements` on the primary at the end.

Measured 2026-12-23 during milestone 3, Postgres 18 to 19:

| Role | Primary execution time | Calls |
| --- | --- | --- |
| Clients | 54,788 ms | 1,199,391 queries, no errors |
| `understudy_recheck` | 16 ms (0.03% of the clients', limit 1%) | 1,385 |
| `understudy_catalog`, which also runs the WAL sampler | | 93 a second (limit 110) |

The 0.03% doesn't show the budget under pressure. Most first-pass differences in this workload belong to shapes that already had a confirmed mismatch, and a failing shape's later differences aren't rechecked. The budget's limits are tested in [internal/recheck/budget_test.go](../internal/recheck/budget_test.go) and [scheduler_test.go](../internal/recheck/scheduler_test.go).

## Added latency

[docs/benchmark-results.md](benchmark-results.md) is the output of `make bench` on 2026-12-23, with a Postgres 19 shadow subscribed to the primary on the same host. The median added p99 over 5 pairs of runs at 2,000 transactions a second was 0.115 ms for `pgbench -S` and -0.163 ms for a read mix, under the 1 ms goal.

The direct p99 alone varied between runs by 0.11 ms for `pgbench -S` and 0.22 ms for the read mix, as much as the measured differences or more, so this host can't measure a cost that small. The negative value doesn't mean the proxy is faster than a direct connection.

The milestone 1 build, which has no shadow path, added about 1.27 ms at p99 on the same host the same day (2 pairs of runs). The cause of that difference hasn't been measured.

## Driver test suites

`make conformance` runs pgx's and psycopg's test suites against the primary directly and through the proxy, and compares the results. [test/conformance](../test/conformance) lists the expected differences.

| Driver | Measured | Build | Result through the proxy |
| --- | --- | --- | --- |
| pgx v5.13.0 | 2026-12-22 | milestone 1 (a30d653) | 1,489 tests pass. One expected difference: `TestConnectProtocolVersion32`, because the proxy negotiates protocol 3.2 down to 3.0 |
| psycopg 3.3.11 | 2026-12-23 | milestone 3 | 5,732 pass and 13 fail, the same counts as directly. The 13 are connection-close and pool race tests that fail against the primary too |

## Fuzzing

`make fuzz` runs each fuzz target, including the framer and both directions of the session observer in [internal/session/fuzz_test.go](../internal/session/fuzz_test.go), for 30 seconds by default. On 2026-12-22, on the milestone 1 build (a30d653), the targets ran about 11 million executions in total with no failures. The count hasn't been taken again since.

## Shutdown under load

The `drain_under_load` case of `TestProxyMilestone1` in [test/integration/proxy_test.go](../test/integration/proxy_test.go) has 20 clients commit 1,000 transactions a second through the proxy and sends SIGTERM after 30 s.

On 2026-12-22, on the milestone 1 build (a30d653), 30,039 transactions committed and all of them were on the primary. Every client ended with 57P01. The test still runs in `make it`, but the commit count from later runs wasn't recorded.
