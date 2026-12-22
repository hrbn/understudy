# Recheck: telling a real difference from replication lag

Status: milestone 0 draft. The budget and scheduler sections describe milestone 3 work.

Understudy runs each safe read on the primary (P0) and again on the shadow (S), a logically replicated copy that runs the candidate version or schema. When the two results differ, the difference is either real or the shadow hasn't caught up yet. In the common case one extra primary read tells them apart. The argument for that has limits, listed below.

## The gate

A shadow job doesn't run as soon as P0 finishes. It waits at a gate until the shadow has applied every transaction P0 could have seen:

1. After P0's response completes, the job asks the WAL sampler for a stamp. The sampler runs `SELECT pg_current_wal_insert_lsn()` on the primary, at most once per 100 ms and only while jobs are waiting. The job gets the first sample that started after P0 completed.
2. The insert position is used, not the write or flush position. Under `synchronous_commit = off` a commit can be visible before its WAL record is written, and the insert position is past every commit record P0 could have seen.
3. The gate polls a progress source every 50 ms and releases jobs whose stamp the shadow has applied past. Stamps only increase, so the gate is a FIFO.

The progress source is the apply worker's `latest_end_lsn` in `pg_stat_subscription` on the shadow ([internal/wal/subscription.go](../../internal/wal/subscription.go)). The other candidate was the subscription slot's `confirmed_flush_lsn`, read on the primary. Both passed every milestone 0 check, and the subscription source costs the primary nothing, so milestone 0 chose it. [docs/milestone-0.md](../milestone-0.md) has the measurements.

## The one-round argument

The gate guarantees the shadow isn't behind P0. It can be ahead. By the time S runs, the shadow may have applied commits that happened after P0. So a difference between P0 and S can be lag in the other direction, and Understudy rechecks it:

1. Run P2, the same query on the primary, after S finishes. It runs under a read-only role, inside `BEGIN READ ONLY ISOLATION LEVEL READ COMMITTED`, with a statement timeout of 4 times P0's duration (at least 10 ms).
2. Compare:
   - **S differs and P2 equals P0: confirmed.** The shadow had applied everything P0 saw, and it can't be ahead of the primary. So the shadow's state when S ran is one the primary passed through between P0 and S. P2, run after S, equals P0, so the primary's answer was the same throughout that interval. A correct shadow must have returned it too.
   - **S equals P2: not reproduced.** The shadow agrees with a later primary state, which is what lag looks like.
   - **P2 differs from both:** the data is changing. P2 becomes the new P0: take a new stamp, wait at the gate, run S′, then P3. After three rounds without a decision, the candidate is unresolved.
3. A timeout or infrastructure error on either side ends the candidate as unresolved.

The round is implemented in [internal/recheck/round.go](../../internal/recheck/round.go), with every branch covered by [round_test.go](../../internal/recheck/round_test.go).

```mermaid
sequenceDiagram
  participant S as Session (hot path)
  participant W as WAL sampler
  participant G as Gate
  participant K as Shadow worker
  participant R as Recheck
  participant P as Primary
  participant H as Shadow
  S->>P: client query
  P-->>S: result P0 (digest)
  S->>G: job
  G->>W: needs stamp
  W->>P: pg_current_wal_insert_lsn()
  P-->>W: L
  W-->>G: stamp L
  G->>G: wait until shadow applied >= L
  G->>K: release job
  K->>H: same query, read-only
  H-->>K: S
  alt S equals P0
    K-->>K: match
  else differs
    K->>R: candidate
    R->>P: P2, read-only role
    P-->>R: P2
    R-->>R: P2 = P0: confirmed / S = P2: not reproduced / else: next round
  end
```

## Where the argument stops working

The argument needs two conditions: the progress source never reports a position the shadow hasn't applied, and the primary doesn't use synchronous replication. Within those, it has three limits:

1. **Change and change back.** If the primary's result changes and returns to the same value between P0 and P2, and S caught the middle state, the difference is confirmed although the shadow is correct. Queue tables and status counts do this. Understudy can't detect it. The queue-table case in milestone 0 measures how often a recheck sees changing data there.
2. **Synchronous replication.** With synchronous replication, a transaction can be sent to the subscriber before the primary makes it visible, for as long as the synchronous standby takes to acknowledge it. The shadow can then be ahead of what P2 sees. v1 doesn't support such primaries: preflight warns when `synchronous_standby_names` is set, and the report repeats the warning.
3. **Order of visibility.** Commits can become visible in a different order from their WAL order. The stamp, taken after P0, covers every commit P0 saw, so this doesn't break the argument.

## Why `latest_end_lsn` is never ahead

In `pg_stat_subscription`, `latest_end_lsn` is the apply worker's `reply_lsn`. The worker sets it only when it handles a keepalive message from the publisher's walsender, to the WAL end position that keepalive carries. Data messages are applied one at a time, in the order they arrive, before the next message is read. Logical decoding sends a transaction when it reaches the commit record, so when the worker handles a keepalive, every transaction that committed before the keepalive's position has been applied on the shadow. (Postgres 18 source: `UpdateWorkerStats` and `LogicalRepApplyLoop` in `src/backend/replication/logical/worker.c`, and `pg_stat_get_subscription` in `launcher.c`.)

Large transactions can be streamed before they commit. On Postgres 16 and later subscribers they can be applied by a parallel worker. At the streamed commit, the leader calls `pa_xact_finish`, which waits for the parallel worker to finish "to maintain commit order" (`applyparallelworker.c`), so the keepalive after it can't be handled first.

The slot's `confirmed_flush_lsn` moves only when the subscriber reports that it has flushed applied changes to disk. That's safe too, but it trails `latest_end_lsn`, which is why jobs wait longer at the gate with it.

Milestone 0 checks this rather than relying on it. A probe writer commits a row every 20 ms and records the insert position after each commit. After every progress poll, the harness checks that every probe recorded at or below the reported position is readable on the shadow. Every 25th probe commits in a 150 kB transaction, and the primary's `logical_decoding_work_mem` is lowered to 64 kB, so those transactions are streamed.

## Budget and scheduling (milestone 3)

Rechecks spend primary time, so they share a budget: 1% of the primary time the proxy measures for client statements, as a token bucket. Each recheck is admitted against its shape's last P0 duration and charged its actual duration. The sampler's queries are charged too, so the 1% limit holds only above a minimum client load, which milestone 0 measures.

Each query shape holds at most one waiting candidate. A newer candidate replaces it and keeps its place in line. When the budget admits a recheck, the scheduler takes the shape that has waited longest, so one busy shape can't use the whole budget. After one confirmed mismatch a shape is failing, and its later candidates aren't rechecked.

## Milestone 0 measurements

[docs/milestone-0.md](../milestone-0.md) has the full results. In short:

- Under lag-only traffic from 100 to 5,000 writes per second, 26,292 first-pass differences were rechecked across four version pairs, and none was confirmed. Every read of a planted difference was confirmed.
- The subscription source never ran ahead in 178,171 checks. A deliberately wrong control source failed the same check 2,520 times.
- A recheck round costs about one more execution of the query. The first-pass mismatch rate is set by how much of the data changes in the roughly 0.1 s between P0 and S, most of which is the 100 ms sample interval. At 1,000 writes per second on a 2,000-row hot set it was 13.7%, more than a 1% budget can recheck when reads dominate client time.
