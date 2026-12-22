# Understudy

A Postgres proxy that relays production traffic to the primary, replays safe reads on a shadow database running a new Postgres version or schema, and reports the results that differ for a reason other than replication lag.

[![ci](https://github.com/hrbn/understudy/actions/workflows/ci.yml/badge.svg)](https://github.com/hrbn/understudy/actions/workflows/ci.yml) Tested primary to shadow pairs: Postgres 15 to 15, 15 to 19, 18 to 18 and 18 to 19.

**Status: milestone 1 of 3, the wire relay.** The proxy relays and observes all traffic, with bounded memory and a graceful drain. Shadowing, comparison and the report arrive in milestones 2 and 3. Milestone 0 built and measured the recheck that separates real differences from lag ([docs/milestone-0.md](docs/milestone-0.md)).

## What works now

- **Relay.** TLS by `SSLRequest` or direct TLS with ALPN, SCRAM relayed to the primary unchanged (including `SCRAM-SHA-256-PLUS` channel binding), cancel requests, protocol version negotiation, COPY in both directions, pipelines, notifications. The proxy holds no passwords ([docs/design/auth-relay.md](docs/design/auth-relay.md)).
- **Observation.** A state machine follows each session's requests and responses, prepared statements, portals, transaction units and reported settings, and hashes every result row. It records each completed statement for the classifier that milestone 2 adds. It never blocks the relay: if it loses track, the session falls back to pass-through ([internal/session](internal/session)).
- **Bounded memory.** A hand-written framer reads every message. Messages up to 1 MiB are decoded; larger ones are copied through in 32 KiB chunks. Backpressure is TCP's, so a slow client slows its own primary connection and nothing queues in the proxy ([internal/wire](internal/wire)).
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
| Added latency | pgbench direct and through the proxy, TLS on both legs ([docs/benchmarks.md](docs/benchmarks.md)) | See the benchmark page |

The integration tests run against real Postgres in Docker on every version pair in CI.

## Running it

```sh
go build -o understudy ./cmd/understudy
cp examples/config.yaml understudy.yaml   # then edit the addresses and file paths
./understudy -config understudy.yaml
```

[examples/config.yaml](examples/config.yaml) is commented. The proxy needs the primary's address, CA, certificate and private key (see [the auth note](docs/design/auth-relay.md) for why), and, from milestone 2, the shadow's connection details. The roles it uses are created by [deploy/sql](deploy/sql).

| Target | What it runs |
| --- | --- |
| `make test` | Unit tests with the race detector |
| `make fuzz` | Each fuzz target for 30 s |
| `make lint` | golangci-lint |
| `make it` | Integration tests against Postgres in Docker |
| `make conformance` | pgx, psql and pgbench through the proxy |
| `make bench` | The latency benchmark (about 45 minutes) |

## Design notes

- [Recheck](docs/design/recheck.md): telling a real difference from replication lag with one extra primary read.
- [Transactions](docs/design/transactions.md): which reads the shadow can reproduce.
- [Authentication](docs/design/auth-relay.md): relaying SCRAM and channel binding.

## Limits

- The proxy holds the primary's TLS private key, because channel binding needs both legs to present the same certificate.
- TLS only. No client certificate authentication, no GSSAPI encryption, and protocol 3.0 only (a request for 3.2 is negotiated down).
- The primary sees the proxy's address for every client connection.
- From milestone 2: statements with a message over 1 MiB are relayed but not shadowed.
