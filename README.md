# Understudy

Understudy is a Postgres proxy for testing an upgrade or a schema change against production traffic. Clients connect to it instead of the primary. It passes their traffic through to the primary, runs the same reads on a shadow database that has the new version or schema, and reports the queries whose results differ.

Logical replication keeps the shadow up to date, but the shadow read always runs after the primary read, so the two often see the data at different moments. Most raw differences come from that timing. Understudy reports a difference only after rechecking it against the primary. Other mirroring proxies, such as [Doppel](https://github.com/trmlabs/doppel) and [PgDog](https://docs.pgdog.dev/features/mirroring), copy traffic to a second database but don't compare the results.

[![ci](https://github.com/hrbn/understudy/actions/workflows/ci.yml/badge.svg)](https://github.com/hrbn/understudy/actions/workflows/ci.yml) CI tests four pairs of primary and shadow versions: Postgres 15 with 15, 15 with 19, 18 with 18, and 18 with 19.

## How it works

```mermaid
flowchart LR
  client([Client]) <--> proxy[Understudy]
  proxy <--> primary[(Primary)]
  primary -. logical replication .-> shadow[(Shadow)]
  proxy -. reads, once the shadow has caught up .-> shadow
  proxy -. rechecks .-> primary
  proxy --> report[Report and metrics]
```

Clients wait only for the primary. After a read completes, Understudy decides whether the shadow can reproduce it (Limits lists the reads it skips). If it can, the read waits in a queue until the shadow has applied every change the primary had made when the read finished, and then runs on the shadow. If the shadow falls behind or goes down, Understudy discards reads to keep the queue within its memory limit, and the report says how many. Clients aren't slowed down.

Understudy then compares the two results: their column types, their row counts, and a hash of their rows that ignores row order. A difference in column types can't be lag, because logical replication doesn't copy schema changes, so it's reported right away. Any other difference might be lag, so Understudy reads the primary again:

- If the primary now returns the shadow's result, the shadow had seen a later state of the data, and the difference is lag.
- If the primary still returns its first result, Understudy reads it twice more, 100 ms and 1 s later, because a commit can reach the shadow slightly before it's visible on the primary. If both reads still return the first result, the difference is confirmed.
- If the primary returns a third result, the data is changing. Understudy starts over with a new shadow read, up to three rounds in all, and then marks the difference unresolved.

These extra primary reads are limited to about 1% of the time the primary spends on client queries. A difference that doesn't fit in that budget is marked unverified.

Each run ends with one of three verdicts:

- `fail`: at least one difference was confirmed, or a column type changed.
- `not_enough_evidence`: nothing failed, but more than 10% of the differences ended unverified or unresolved, fewer than 80% of the reads that could be shadowed belong to query shapes that were compared at least 20 times, or the subscription reported an error.
- `pass`: none of the above.

## Try the demo

```sh
make demo
```

This starts a Postgres 18 primary, a Postgres 19 shadow, a load generator, the proxy, Prometheus and Grafana. The shadow has two deliberate defects: a `numeric(18,6)` column narrowed to `numeric(18,2)`, and a different collation. The run lasts 15 minutes and writes its report to `deploy/compose/reports`. Grafana is on http://localhost:3000.

To see how Understudy handles faults, run `scripts/kill-shadow.sh` or `scripts/pause-replication.sh` while the demo runs. To check for false alarms, `make demo-aa` runs the same load against a shadow without defects. `make demo-down` removes everything.

![The Understudy dashboard during the demo. The shadow was killed for 60 seconds near the start: shadow work was dropped, and the circuit breaker tripped and recovered.](docs/images/dashboard.png)

[docs/sample-report.md](docs/sample-report.md) is the report from that run, and [docs/sample-report.json](docs/sample-report.json) is the same report as JSON. Its verdict is `fail`, and it reports both defects.

[docs/results.md](docs/results.md) has the results of the longer runs: an identical shadow over 1 million reads, the load the rechecks put on the primary, the latency the proxy adds, the driver test suites, fuzzing and shutdown under load.

## Run it against your databases

The primary needs `wal_level = logical` and a publication for the tables you want shadowed, and the shadow needs a subscription to that publication. [deploy/compose/setup](deploy/compose/setup) has the SQL the demo uses, and [deploy/sql](deploy/sql) has scripts that create the database roles the proxy connects as.

```sh
go build -o understudy ./cmd/understudy
cp examples/config.yaml understudy.yaml   # then edit the addresses and file paths
./understudy -config understudy.yaml
```

The config needs the primary's address, the CA certificate that signed the primary's certificate, the primary's certificate and private key (Limits explains why), the shadow's connection details, and the names of the publication and subscription. [examples/config.yaml](examples/config.yaml) explains each setting in comments, and [docs/config-reference.md](docs/config-reference.md) lists every setting with its default. At startup, Understudy checks the replication setup and reports what's missing.

## Development

`make test` runs the unit tests with the race detector, `make lint` runs golangci-lint, and `make fuzz` runs each fuzz target for 30 seconds.

The other test targets need Docker. `make it` runs the integration tests against Postgres containers. `make conformance` runs the pgx and psycopg test suites, a psql session and pgbench through the proxy, and also needs network access to download pgx and psycopg. `make bench` measures the latency the proxy adds, which takes about 45 minutes.

## Limits

- The proxy needs the primary's TLS private key. Over TLS, libpq and the drivers built on it use SCRAM channel binding by default, which ties authentication to the server's certificate, so the proxy has to present the primary's certificate. Managed Postgres services don't give out their keys, so Understudy can't be used with them.
- Clients must connect with TLS. Client certificate and GSSAPI authentication aren't supported, and a request for protocol 3.2 is negotiated down to 3.0.
- The primary sees every connection as coming from the proxy's address.
- Each proxy shadows one database. Sessions connected to other databases are passed through but not shadowed.
- Some reads aren't shadowed because the shadow can't reproduce what they saw: reads in `REPEATABLE READ` or `SERIALIZABLE` transactions, reads after a transaction's first write, and reads before a write when the transaction then writes a table they read. Statements aren't shadowed either if they arrive in a protocol message larger than 1 MiB, or if their SQL and parameters together exceed 64 KiB. The verdict covers only the reads that were shadowed, and the report lists the most frequent skipped queries and why each was skipped.
- Understudy doesn't see writes made by triggers, including foreign key `ON DELETE` and `ON UPDATE` actions. A read that comes before such a write in the same transaction can be shadowed and show a difference.
- Two cases can confirm a difference even though the shadow is correct. A result that changes and then changes back between the first and second primary reads, as queue tables often do, looks like a stable result. And if the primary takes more than about 1.1 seconds to make a commit visible, the commit can reach the shadow while the extra primary reads still miss it.
- On a primary that uses synchronous replication, the recheck can't rule out lag, so a confirmed difference may still be lag. Understudy warns at startup when `synchronous_standby_names` is set.

Released under the [MIT license](LICENSE).
