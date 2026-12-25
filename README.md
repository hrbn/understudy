# Understudy

A Postgres proxy that relays production traffic to the primary, replays safe reads on a shadow database running a new Postgres version or schema, and reports the results that differ for a reason other than replication lag.

[![ci](https://github.com/hrbn/understudy/actions/workflows/ci.yml/badge.svg)](https://github.com/hrbn/understudy/actions/workflows/ci.yml) Tested primary to shadow pairs: Postgres 15 to 15, 15 to 19, 18 to 18 and 18 to 19. **Status: milestone 3 of 3.** The relay, the shadow path, the recheck and the run report are built.

```mermaid
flowchart LR
  client([Client]) <-->|wire protocol, TLS| session
  subgraph hot["Hot path: never waits on the shadow"]
    session[Session relay and observer] <--> primary[(Primary)]
  end
  session -.->|completed statement| classifier[Classifier]
  subgraph shadowpath["Shadow path: bounded queues that drop instead of blocking"]
    classifier -->|safe read| gate[Gate: waits until the shadow has applied the stamp]
    sampler[WAL sampler] -->|stamp| gate
    gate --> workers[Shadow workers]
    workers <--> shadow[(Shadow)]
    workers -->|first-pass difference| recheck[Recheck within a 1% budget]
    recheck <-->|read-only role| primary
  end
  primary -. logical replication .-> shadow
  workers --> results[Results store]
  recheck --> results
  results --> report[Run report: JSON and Markdown]
  results --> metrics[Prometheus metrics]
```

## Skills: what's hard here

| Skill | Where it shows | Code | Test | Evidence |
| --- | --- | --- | --- | --- |
| Binary protocol state machines | A hand-written framer, and a session observer that follows the v3 protocol in both directions: extended query, pipelines, COPY, cancel, and SCRAM relayed with channel binding | [internal/wire](internal/wire), [internal/session](internal/session) | [fuzz_test.go](internal/session/fuzz_test.go), [test/conformance](test/conformance) | pgx's and psycopg's own test suites give the same results through the proxy as directly, except one expected difference (protocol 3.2): 1,489 and 5,732 tests pass. No failures in about 11 million fuzz executions |
| Async concurrency and backpressure | The session hands statements to the shadow path without waiting. Every queue is bounded by bytes, and a full one drops work with a counted reason | [internal/shadow](internal/shadow), [internal/classify](internal/classify) | [shadow_path_test.go](test/integration/shadow_path_test.go), [proxy_test.go](test/integration/proxy_test.go) | A killed, paused or slow shadow didn't change the proxy's time per message; a client reading 1 GiB slowly grew the proxy's memory by 0.2 MiB |
| Transaction semantics | Deciding which reads the shadow can reproduce: autocommit and `READ COMMITTED` reads before a transaction's first write, held until the transaction ends and skipped if it then wrote a table they read. WAL stamps and the one-round recheck | [internal/classify](internal/classify), [internal/recheck](internal/recheck), [internal/wal](internal/wal) | [hold_test.go](internal/classify/hold_test.go), [round_test.go](internal/recheck/round_test.go), [demo_test.go](test/integration/demo_test.go) | No confirmed mismatch against an identical shadow under writes; the recheck measurements in [docs/milestone-0/data](docs/milestone-0/data) |
| Telemetry | Prometheus metrics, including forward-delay and scheduler-latency histograms; a run report that accounts for every statement; logs without query values | [internal/telemetry](internal/telemetry), [internal/report](internal/report), [deploy/compose/grafana](deploy/compose/grafana) | [metrics_test.go](internal/telemetry/metrics_test.go), [report_test.go](internal/report/report_test.go) | [The dashboard](docs/images/dashboard.png) and [a sample report](docs/sample-report.md) from the demo |
| Reliability patterns | A circuit breaker on the shadow, preflight checks, a budget that protects the primary from rechecks, and a graceful drain on SIGTERM | [internal/shadow/breaker.go](internal/shadow/breaker.go), [internal/lifecycle](internal/lifecycle), [internal/preflight](internal/preflight) | [admission_test.go](internal/shadow/admission_test.go), [drain_test.go](internal/lifecycle/drain_test.go) | A drain under 1,000 commits a second lost none; the breaker tripped within 15 s of a shadow kill and recovered 9 s after the restart |

## Headline numbers

| Claim | Result | Method |
| --- | --- | --- |
| Planted defects are caught | A fail verdict on all three planted shapes. A column narrowed from `numeric(18,6)` to `numeric(18,2)` gives a column shape mismatch and a confirmed value mismatch in the monthly totals; a changed collation gives a confirmed row count mismatch | `TestPlantedDefects` in [demo_test.go](test/integration/demo_test.go), and the demo |
| No false alarms on an identical shadow | 0 confirmed mismatches over 1,000,101 shadowed reads (Postgres 18 to 18, about 2 hours, writes at 70 a second); all 61 first-pass differences were rechecked and not reproduced | `TestAAReplica` in [demo_test.go](test/integration/demo_test.go) |
| Paused replication isn't reported as a defect | No confirmed mismatch; the verdict is not enough evidence | `TestPausedReplication` in [demo_test.go](test/integration/demo_test.go) |
| Rechecks stay within 1% of the primary's time | At 2,000 queries a second for 10 minutes, the recheck role used 16 ms of primary execution time against the clients' 54,788 ms (0.03%), by `pg_stat_statements`; the WAL sampler and catalog made 93 small queries a second | `TestPrimaryLoad` in [demo_test.go](test/integration/demo_test.go) |
| The shadow can't slow clients | 0 failed transactions with the shadow killed, paused or 200 ms slower; the proxy's time per message stayed at p99.9 ≤ 31 µs | [shadow_path_test.go](test/integration/shadow_path_test.go) |
| Added latency | With the shadow path running, median added p99 over 5 pairs of runs at 2,000 transactions a second: 0.12 ms (`pgbench -S`) and -0.16 ms (a read mix), under the 1 ms goal. A negative value means the proxy's tail was below the direct tail, so this host can't resolve a cost that small. The milestone 1 build, which has no shadow path, added 1.27 ms on the same host the same day; the cause of the difference isn't measured yet | [bench/run.sh](bench/run.sh), [docs/benchmark-results.md](docs/benchmark-results.md) |
| Shutdown loses no committed work | 30,039 commits under SIGTERM, all on the primary | [proxy_test.go](test/integration/proxy_test.go) |

## The demo

```sh
make demo
```

This starts a Postgres 18 primary, a Postgres 19 shadow with two planted defects, a load generator, the proxy, Prometheus and Grafana. The run lasts 15 minutes and writes its report to `deploy/compose/reports`. Grafana is on http://localhost:3000. `scripts/kill-shadow.sh` and `scripts/pause-replication.sh` inject faults while it runs. `make demo-aa` runs the same load against an identical shadow, and `make demo-down` removes everything.

![The Understudy dashboard during the demo. The shadow was killed for 60 seconds near the start: jobs were dropped, the gate filled, and the breaker tripped and recovered.](docs/images/dashboard.png)

[docs/sample-report.json](docs/sample-report.json) is the report from that run. It fails on all three planted shapes, with 81% coverage and 6% of candidates unverified; 7,884 jobs were dropped while the shadow was down. [docs/sample-report.md](docs/sample-report.md) is its Markdown, rendered again from the JSON with `understudy -markdown` after a wording fix to the template.

## Why a confirmed mismatch is real

The proxy runs a read on the primary (P0) and later on the shadow (S). Before S runs, the job waits until the shadow has applied the primary's WAL past a position sampled after P0 finished, so the shadow isn't behind P0. It can be ahead. When S differs from P0, the proxy reads the primary again (P2), as a read-only role:

- If P2 equals S, the shadow showed a later state of the primary. That's lag, and the candidate ends as not reproduced.
- If P2 equals P0, the primary kept P0's answer while the shadow returned something else. The proxy waits 100 ms and reads once more, because a commit reaches the shadow slightly before the primary makes it visible, then waits 1 s and reads again for a primary too busy to make it visible sooner. If both reads still equal P0, the mismatch is confirmed.
- If P2 differs from both, the data is changing. The round repeats up to three times before the candidate ends unresolved.

The argument has limits. A result that changes and changes back between P0 and P2 is confirmed although the shadow is correct, and queue tables do this. A commit the primary takes more than about 1.1 s to make visible is confirmed too. Synchronous replication holds open the window that the rereads cover, so a primary with `synchronous_standby_names` set gets a warning. Rechecks are paid from a budget of 1% of the client statements' primary time, and a candidate the budget can't cover ends unverified. Once a candidate is admitted, its two rereads run even if they put the budget in debt, and no new candidate is admitted until earnings repay it, so the 1% holds over a run and can be exceeded briefly. A run with more than 10% of its candidates unverified, or with less than 80% of the reads it could shadow covered, ends in not enough evidence.

## Running it against your databases

```sh
go build -o understudy ./cmd/understudy
cp examples/config.yaml understudy.yaml   # then edit the addresses and file paths
./understudy -config understudy.yaml
```

[examples/config.yaml](examples/config.yaml) is commented. The proxy needs the primary's address, CA, certificate and private key (see Limits for why), the shadow's connection details, and the publication and subscription names. [deploy/sql](deploy/sql) has the scripts that create the proxy's roles, and [docs/config-reference.md](docs/config-reference.md) lists every config key with its default.

| Target | What it runs |
| --- | --- |
| `make test` | Unit tests with the race detector |
| `make fuzz` | Each fuzz target for 30 s |
| `make lint` | golangci-lint |
| `make it` | Integration tests against Postgres in Docker |
| `make conformance` | pgx's and psycopg's test suites, a psql session and pgbench through the proxy |
| `make bench` | The latency benchmark (about 45 minutes) |
| `make demo` | The Compose demo |

## Limits

- The proxy holds the primary's TLS private key, because channel binding needs both legs to present the same certificate. That rules out managed Postgres services, whose keys you don't have.
- TLS only. No client certificate authentication, no GSSAPI encryption, and protocol 3.0 only (a request for 3.2 is negotiated down).
- The primary sees the proxy's address for every client connection.
- Statements with a message over 1 MiB are relayed but not shadowed.
- One database: sessions connected to a database other than the one the catalog was read from are relayed but not shadowed.
- Reads inside `REPEATABLE READ` and `SERIALIZABLE` transactions, and reads after a write in the same transaction, can't be reproduced on the shadow and are skipped. So are reads before a write when the transaction then wrote a table they read. Writes made by triggers, including foreign-key `ON DELETE` and `ON UPDATE` actions, aren't seen, so a read before one can be shadowed and differ.
- During a drain, a query that arrives after the proxy has decided to close its idle session gets 57P01 before it runs.
- The verdict covers the reads that were shadowed. The report lists the busiest skipped shapes and why they were skipped.

Existing Postgres mirroring proxies copy traffic to a second database without comparing results. [Doppel's README](https://github.com/trmlabs/doppel) describes latency comparison only, and [PgDog's mirroring documentation](https://docs.pgdog.dev/features/mirroring) says the mirror's results are discarded.

Released under the [MIT license](LICENSE).
