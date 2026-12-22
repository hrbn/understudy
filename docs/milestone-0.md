# Milestone 0: the recheck prototype

Milestone 0 tested the part of Understudy most likely to fail: telling a real difference between primary and shadow from replication lag, without false alarms and within 1% of the primary's time. [docs/design/recheck.md](design/recheck.md) explains the gate and the one-round recheck.

## Results

- **Lag alone never produced a confirmed mismatch with the chosen source.** Across four version pairs and both progress sources, 26,292 first-pass differences under lag-only traffic (100 to 5,000 writes per second, `synchronous_commit = off`, and a 10 s replication pause) were all rechecked. None was confirmed and none ended unresolved. Later runs under heavy CPU load found one confirmed lag-only difference with the slot source, which wasn't chosen, and none with the subscription source ([Under CPU load](#under-cpu-load)).
- **A planted difference was never dismissed.** On an otherwise idle machine, 5,690 of 5,690 reads of a row changed on the shadow ended confirmed. Under heavy CPU load, about 1 in 600 ended unresolved because a confirming read hit its statement timeout, and none ended as not reproduced.
- **The progress source is `pg_stat_subscription.latest_end_lsn`** on the shadow. It never reported a position the shadow hadn't applied in 178,171 checks. A deliberately wrong control source failed the same check 2,520 times, so the check can catch a source that runs ahead.
- **The 1% budget is too small for read-heavy, write-heavy workloads.** A recheck costs about one more run of the query. When reads dominate client time, rechecking every first-pass difference costs about the first-pass mismatch rate, which was 13.7% at 1,000 writes per second in this harness. Milestone 3 has to choose what to do about that (see [Consequences for later milestones](#consequences-for-later-milestones)).

## Setup

The harness is [test/integration/recheck_test.go](../test/integration/recheck_test.go). It runs the recheck code ([internal/recheck](../internal/recheck), [internal/wal](../internal/wal), [internal/digest](../internal/digest)) against real servers through the adapters in [test/integration/adapters.go](../test/integration/adapters.go). There's no proxy yet. The harness plays the client, the shadow worker and the recheck itself.

- **Servers.** A primary and a shadow in Docker ([internal/pgtest](../internal/pgtest)), joined by logical replication over TLS. The roles come from [deploy/sql](../deploy/sql), so every shadow read runs as `understudy_shadow` and every confirming read as `understudy_recheck`, both read-only.
- **Schema.** [testdata/m0.sql](../test/integration/testdata/m0.sql): a ledger of 2,000 rows that the writer updates, 1,000 rows it never touches, and a queue table.
- **Writer.** Up to 32 connections at a set rate: 70% point updates on the ledger's 2,000 hot rows, 20% queue inserts, 10% queue rows marked done.
- **Readers.** 16 connections, each running the first pass in a loop: P0 on the primary, a stamp from the WAL sampler, S on the shadow once the gate releases it, then the recheck when the digests differ. Reads are point lookups (60%, some with binary results) and per-account totals over 10 hot rows (40%).
- **Settings.** The design's defaults: WAL sample interval 100 ms, progress poll every 50 ms, gate window 30 s, at most 3 recheck rounds, recheck timeout 4 times P0 with a 10 ms floor. The budget admitted every recheck, so the cost could be measured.
- **Hardware.** Apple M5 Max (18 cores), macOS 27.3, OrbStack 29.8.2 with a 16 GB VM. Postgres 15.20, 18.7 and 19.0 images. All times are measured by the client, as the proxy will measure them, so they include the Docker network round trip.

Each scenario ran for 60 s on Postgres 18 to 19 and for 20 s on 15 to 19, 15 to 15 and 18 to 18. The raw numbers are in [milestone-0/data](milestone-0/data).

## Choosing the progress source

The gate waits for a progress source to report that the shadow has applied past a job's stamp. There were two candidates:

- **Subscription:** `latest_end_lsn` of the apply worker's row in `pg_stat_subscription`, read on the shadow.
- **Slot:** `confirmed_flush_lsn` of the subscription's slot in `pg_replication_slots`, read on the primary.

Both passed every check on every version pair. The design picks the subscription source in that case, because polling it costs the primary nothing. `understudy_catalog` reads `latest_end_lsn` without extra grants, as the cluster test in [internal/pgtest](../internal/pgtest/cluster_test.go) checks. It's also faster:

| Postgres 18 to 19, 1,000 writes/s | Subscription | Slot |
| --- | --- | --- |
| Gate wait, median | 18 ms | 194 ms |
| Gate wait, 99th percentile | 50 ms | 246 ms |
| First-pass mismatch rate | 13.7% | 24.7% |
| Polling cost charged to the primary | none | 8.9 ms per second |

The slot trails because it moves only when the subscriber reports that it has flushed applied changes to disk. A longer gate wait means S runs later, and more of the data has moved by then.

### Never ahead

A probe writer commits a row every 20 ms and records `pg_current_wal_insert_lsn()` after each commit. After every poll, the harness checks that every probe recorded at or below the reported position is readable on the shadow. Every 25th probe commits inside a 150 kB transaction, and the primary's `logical_decoding_work_mem` is set to 64 kB, so those transactions are streamed. On Postgres 16 and later subscribers they're applied by parallel workers.

| Source | Checks | Violations |
| --- | --- | --- |
| Subscription | 178,171 | 0 |
| Slot | 185,660 | 0 |
| Control: the primary's insert position | 84,733 | 2,520 |

The checks span all four version pairs and every scenario, including the replication pause. The control ran on 18 to 19 only. The slot decoded between 568 and 1,691 streamed transactions per run on pairs with a Postgres 16 or later subscriber. On 15 to 15 nothing streamed, because Postgres 15 subscribers default to `streaming = off`.

### Idle primary

A stamp taken right after one commit on an otherwise idle primary has to pass within the gate window of 30 s. Neither the sampler nor the progress poll writes WAL, so only the walsender's keepalives can move `latest_end_lsn` past the stamp.

| | Attempts | Median | Slowest |
| --- | --- | --- | --- |
| Subscription, through the gate's 50 ms poll | 24 | 42 ms | 10.4 s |
| Subscription, polled directly ([progress_test.go](../internal/wal/progress_test.go)) | 120 | 1 ms | 53 ms |
| Slot, through the gate's 50 ms poll | 24 | 245 ms | 446 ms |

One subscription attempt, on Postgres 15 to 15, waited 10.4 s. The walsender pings the subscriber after sending a transaction only while the subscriber hasn't yet reported writing that far (`WalSndWaitForWal` in `walsender.c`). When the subscriber's report arrives first, no keepalive follows, and `latest_end_lsn` stays behind until new WAL moves the walsender again. On an idle primary, the next WAL is likely the background writer's standby snapshot, which it logs every 15 s after any activity. That would bound the wait near 15 s, inside the gate window. That bound comes from reading the source. One slow case in 144 recorded attempts doesn't measure it.

## First-pass mismatches

The gate makes sure the shadow isn't behind P0. It can be ahead. S runs after a stamp wait (median 61 ms to 79 ms, set by the 100 ms sample interval) and a gate wait (median 18 ms to 36 ms). Any read whose rows were updated in that time differs from P0, and the recheck finds S equal to P2.

| Postgres 18 to 19, subscription | 100 writes/s | 1,000 writes/s | 5,000 writes/s |
| --- | --- | --- | --- |
| Reads | 9,607 | 9,605 | 9,495 |
| First-pass mismatch rate | 1.3% | 13.7% | 41.9% |
| Estimate from the model below | 1.6% | 14% | 43% |
| Confirmed | 0 | 0 | 0 |
| Unresolved | 0 | 0 | 0 |
| Recheck rounds per candidate | 1.00 | 1.00 | 1.03 |

The estimate assumes each hot row is updated at random, at 70% of the write rate spread over 2,000 rows, and that a read mismatches when any row it touches was updated in the 0.1 s between P0 and S. A point read touches one hot row and an account total touches 10. For another workload, the same arithmetic gives a first estimate: the per-row update rate, times the rows a read touches, times about 0.1 s.

`synchronous_commit = off` behaved like the normal case (12.6% at 1,000 writes per second, none confirmed), which supports using the WAL insert position for stamps. A 10 s replication pause held reads at the gate for up to 10.06 s and released them when replication resumed, with none confirmed.

## Cost

| Postgres 18 to 19, subscription | 100 writes/s | 1,000 writes/s | 5,000 writes/s | Queue table |
| --- | --- | --- | --- | --- |
| Primary time per candidate | 1.41 ms | 0.39 ms | 0.58 ms | 16.97 ms |
| Recheck time as a share of client primary time | 0.62% | 0.72% | 0.44% | 27% |
| Sampler time per second | 4.9 ms | 2.0 ms | 3.5 ms | 3.1 ms |

A recheck round costs about one more execution of the same query: P2 is the same statement on the same primary.

**Minimum client load.** The sampler takes at most 10 samples per second while jobs wait, which cost up to about 5 ms of primary time per second here. For that fixed cost alone to stay within 1%, the client needs about 0.5 s of primary time per second, for example 500 statements per second averaging 1 ms. Rechecks need more on top. With the slot source, its polling adds 6 ms to 16 ms per second, and the minimum rises to about 1 s to 2 s of client primary time per second.

**The budget.** The recheck shares above look small because the harness's client time is mostly writes, each about 1 ms because of the commit, while 16 readers make about 160 reads per second. Rechecking every candidate costs about (first-pass mismatch rate) × (shadowed reads' share of client primary time). In a read-heavy application at this harness's write intensity, that's close to the mismatch rate itself, 13.7% at 1,000 writes per second, and the 1% budget covers about one candidate in fourteen. The rest would end as unverified (budget). Above 10% unverified, the run's verdict is "not enough evidence".

## Changing data: the queue table

Half the reads in the queue scenario counted queue rows by status while the writer inserted and completed them.

| Queue scenario, all pairs | Subscription | Slot |
| --- | --- | --- |
| Candidates | 6,345 | 3,105 |
| Unresolved after 3 rounds | 2,894 (46%) | 1,811 (58%) |
| Confirmed | 0 | 0 |

Each round's P2 differed from both P0 and S, because the counts move every few milliseconds. These rechecks also cost much more (17 ms per candidate), because the count scans a growing table. No count was confirmed, so the change-and-change-back limit didn't cause a false alarm in these runs. They don't rule it out.

## Under CPU load

The first CI run of the harness, on GitHub's shared runners, failed: on 15 to 19 and on 15 to 15, 310 of 312 planted reads ended confirmed, where the harness required all of them. The harness didn't yet record why. To reproduce it, the harness ran twice more on 15 to 15 with 18 containers each spinning one CPU, on this 18-core machine.

| 15 to 15, 18 CPU burners | Subscription | Slot |
| --- | --- | --- |
| Planted reads confirmed, run 1 | 628 of 629 | 281 of 281 |
| Planted reads confirmed, run 2 | 591 of 592 | 262 of 262 |
| Lag-only candidates, run 2 | 2,489 | 1,505 |
| Lag-only candidates confirmed, run 2 | 0 | 1 |

Both planted reads that weren't confirmed ended unresolved with "primary recheck failed with 57014": the confirming read on the primary ran past its statement timeout (4 times P0, at least 10 ms) on a starved CPU. Neither was dismissed as not reproduced. A timeout ending as unresolved is the designed outcome, so the harness now checks the safety property instead of a count: no planted read may end as not reproduced or match, every unresolved one must have failed on a query error or a timeout, and at most 2% may end unresolved.

The loaded runs also showed a bug in the harness's adapters. A `COMMIT` cancelled by its statement timeout left the connection in an aborted transaction, so every later read on it failed with 25P02. The adapter now rolls back after a failed `COMMIT`. Separately, the recheck round now ends as unresolved, before any primary read, when P0 or S failed with an infrastructure error (a timeout or a lost connection), because such a failure says nothing about the data.

The one confirmed lag-only difference came from the slot source at 5,000 writes per second. Its never-ahead check found no violation in that run, and the cause isn't known. Two explanations fit: the slot's `confirmed_flush_lsn` ran ahead only between the check's 10 ms polls, or a starved apply worker made the change-and-change-back case happen on a point lookup. The subscription source, which milestone 0 chose, confirmed none of 2,489 lag-only candidates in the same run. The evidence for the choice is unchanged, and this result is one more reason not to switch to the slot source.

## Limits of this evidence

- One machine, with both servers in Docker on the same host. Network round trips are sub-millisecond; across real networks, gate and stamp waits grow and so does the mismatch rate.
- A synthetic workload with a small hot set. The mismatch model is the part that carries over.
- Times are measured by the client and include the network. `pg_stat_statements` will be the authoritative check for G5 in milestone 3.
- The never-ahead check runs every 10 ms. A source that runs ahead only briefly, between polls, could go unnoticed. The control shows the check catches one that's ahead often.
- Synchronous replication isn't tested. The design doesn't support it in v1.

## Consequences for later milestones

These are open decisions for milestone 3, recorded here with the numbers that bear on them:

1. **Shorten the time from P0 to S.** Most of it is the 100 ms sample interval. Sampling every 20 ms would cut the median stamp wait from about 70 ms to about 10 ms, the time from P0 to S from about 95 ms to about 35 ms, and the mismatch rate by about half or more, at up to five times the sampler's fixed cost, which raises the minimum client load. With the subscription source, the gate can poll faster at no cost to the primary.
2. **Raise the default budget fraction, or let users choose it.** A 1% budget can recheck every candidate only when the first-pass mismatch rate times the reads' share of client time stays under about 1%.
3. **Treat shapes like the queue count differently.** They resolve rarely and cost much more per recheck. Per-shape rationing already limits what they spend, but every candidate they leave unresolved counts toward the 10% unverified limit.

## Reproducing

```sh
# The harness: 20 s per scenario by default, about 6 minutes.
PG_PRIMARY_VERSION=18 PG_SHADOW_VERSION=19 UNDERSTUDY_M0_SECONDS=60 \
UNDERSTUDY_M0_DATA_DIR=docs/milestone-0/data \
  go test -tags integration -count 1 -run TestRecheckHarness -v -timeout 60m ./test/integration/

# The idle distribution.
PG_PRIMARY_VERSION=15 PG_SHADOW_VERSION=15 UNDERSTUDY_IDLE_ATTEMPTS=60 \
UNDERSTUDY_M0_DATA_DIR=docs/milestone-0/data \
  go test -tags integration -count 1 -run TestSubscriptionSourceOnIdlePrimary -v ./internal/wal/
```

Files in [milestone-0/data](milestone-0/data), one per version pair:

- `results-*.csv`: one row per source and scenario.
- `never-ahead-*.csv`: checks and violations per source.
- `idle-*.csv`: idle attempts in the harness.
- `idle-distribution-*.csv`: the directly polled idle attempts.
