# Understudy

A Postgres proxy that relays production traffic to the primary, replays safe reads on a shadow database running a new Postgres version or schema, and reports the results that differ for a reason other than replication lag.

[![ci](https://github.com/hrbn/understudy/actions/workflows/ci.yml/badge.svg)](https://github.com/hrbn/understudy/actions/workflows/ci.yml) Tested primary to shadow pairs: Postgres 15 to 15, 15 to 19, 18 to 18 and 18 to 19.

**Status: milestone 2 of 3, the shadow path.** The proxy relays all traffic, replays the reads it can prove are safe on the shadow, and compares the results. Rechecking first-pass differences against the primary and the run report arrive in milestone 3. Milestone 0 built and measured that recheck; its raw results are in [docs/milestone-0/data](docs/milestone-0/data).

## What works now

- **Relay.** TLS by `SSLRequest` or direct TLS with ALPN, SCRAM relayed to the primary unchanged (including `SCRAM-SHA-256-PLUS` channel binding), cancel requests, protocol version negotiation, COPY in both directions, pipelines, notifications. The proxy holds no passwords ([internal/session](internal/session), [internal/frontend](internal/frontend)).
- **Observation.** A state machine follows each session's requests and responses, prepared statements, portals, transaction units and reported settings, and hashes every result row. It hands each completed statement to the classifier. It never blocks the relay: if it loses track, the session falls back to pass-through ([internal/session](internal/session)).
- **Bounded memory.** A hand-written framer reads every message. Messages up to 1 MiB are decoded; larger ones are copied through in 32 KiB chunks. Backpressure is TCP's, so a slow client slows its own primary connection and nothing queues in the proxy ([internal/wire](internal/wire)).
- **Classification.** Each statement is parsed with Postgres's own parser (`pg_query_go`) and shadowed only if it can't write and the shadow can reproduce its result: a read of published tables, through views and SQL functions traced to what they read, with no volatile function, in a transaction that hasn't written and runs under `READ COMMITTED`. Every other statement is skipped with one of 38 reasons ([internal/classify](internal/classify)).
- **Shadow path.** A job waits in the gate until the shadow has applied the primary's WAL past the point where the client's statement started, then a worker runs it inside `BEGIN READ ONLY` with statement and lock timeouts, as a role that can't write. The first pass compares row count, column shapes and an order-independent hash of every value ([internal/shadow](internal/shadow), [internal/compare](internal/compare)).
- **Breaker.** A hand-written circuit breaker stops sending work to a shadow that's failing and probes it again with trial jobs. Preflight holds it open while the subscription isn't ready ([internal/shadow](internal/shadow), [internal/preflight](internal/preflight)).
- **Accounting.** Every statement the proxy sees ends shadowed, skipped or dropped, with a reason, and the three counts add up to the statements seen.
- **Graceful drain.** On SIGTERM, `/readyz` turns 503, the listener closes, and each session closes at its next idle point. Sessions still in a transaction at the deadline close with 57P01. A second signal exits at once ([internal/lifecycle](internal/lifecycle)).
- **Telemetry.** Prometheus metrics, `/healthz`, `/readyz` and pprof on the admin listener. The log handler drops query parameters, result values and any SQL that isn't normalized ([internal/telemetry](internal/telemetry)).

## Evidence

| Claim | Check | Result |
| --- | --- | --- |
| Memory doesn't grow with result size | A client reads 1 GiB of 8 KiB rows at 8 MiB/s ([proxy_test.go](test/integration/proxy_test.go)) | 0.2 MiB resident growth (limit 16 MiB) |
| Memory doesn't grow with value size | Ten clients each write and read back a 256 MiB `bytea` at once | 2.5 MiB resident growth (limit 32 MiB) |
| Drain loses no committed work | 20 clients commit 1,000 transactions/s; SIGTERM after 30 s | 30,039 commits, all on the primary; every client ended with 57P01 |
| Cancel works through the proxy | `pg_sleep(10)` cancelled by the client | Ended with 57014 in 12 ms |
| Clients behave as they do directly | pgx's own test suite, a psql session and pgbench in three protocol modes ([test/conformance](test/conformance)) | 1,489 pgx tests pass; one expected difference (protocol 3.2); identical psql output |
| The parsers don't crash on bad input | Fuzzing the framer and both directions of the observer | No failures in about 11 million executions |
| Added latency | pgbench direct and through the proxy, TLS on both legs ([bench/run.sh](bench/run.sh)) | Median added p99 over 5 runs: 1.12 ms (`pgbench -S`) and 1.43 ms (a read mix), over the 1 ms goal for milestone 3 ([docs/benchmark-results.md](docs/benchmark-results.md)) |
| The shadow can't slow clients | `pgbench -S` at 500/s for 3 minutes, healthy, then with the shadow killed, paused and 200 ms slower ([shadow_path_test.go](test/integration/shadow_path_test.go)) | 0 failed transactions in each run of about 90,000. The proxy's own time didn't change: the time a message spends in the proxy had p99.9 ≤ 31 µs, and its goroutines' wait for a thread p99.9 ≤ 250 µs, in every run, with at most 3 of about 360,000 over 1 ms (limit: no worse than the healthy run, and at most 0.01% over 1 ms). Client p99 was 2.09 ms healthy; 1.86 ms killed, 1.77 ms paused, 1.87 ms slow. It isn't checked: everything runs on one machine, where the shadow Postgres competes with the primary for CPU, and over five runs the healthy run's p99 alone ranged from 2.09 to 2.90 ms |
| The breaker trips and recovers | The same runs | Tripped within 15 s of the kill. Back to Normal 9 s after the shadow restarted, and within a second of it being unpaused (limit 70 s) |
| Every statement is accounted for | The same runs: `statements_total` summed against `statements_seen_total` | 374,463 seen = 194,113 shadowed + 5 skipped + 180,345 dropped |
| The proxy's roles can't write, even past the classifier | A data-modifying CTE, a volatile function that inserts, `nextval` and an insert through a view, run directly as each role in three transaction modes | All 24 attempts fail with 25006 or 42501, and nothing is written |
| Preflight catches a bad setup | A table without a replica identity, a recheck role with write grants, a paused shadow, a table still syncing, an apply error ([preflight_test.go](internal/preflight/preflight_test.go)) | Startup stops on the first two; the breaker is held open for the next two; the last is reported |
| The classifier doesn't crash on bad input | Fuzzing the classifier with SQL from its fixtures | No failures in 9.4 million executions in 60 s |

The integration tests run against real Postgres in Docker on every version pair in CI.

## Running it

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
| `make conformance` | pgx, psql and pgbench through the proxy |
| `make bench` | The latency benchmark (about 45 minutes) |

## Limits

- The proxy holds the primary's TLS private key, because channel binding needs both legs to present the same certificate.
- TLS only. No client certificate authentication, no GSSAPI encryption, and protocol 3.0 only (a request for 3.2 is negotiated down).
- The primary sees the proxy's address for every client connection.
- Statements with a message over 1 MiB are relayed but not shadowed.
- One database: sessions connected to a database other than the one the catalog was read from are relayed but not shadowed.
- Reads inside `REPEATABLE READ` and `SERIALIZABLE` transactions, and reads after a write in the same transaction, can't be reproduced on the shadow and are skipped.
