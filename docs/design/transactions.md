# Transactions: which reads the shadow can reproduce

Status: milestone 1 draft. Milestone 1 builds the session's half (unit boundaries). The classifier's half (clean and dirty units, isolation levels) arrives in milestone 2, and this note becomes final in milestone 3.

Understudy replays a client's read on the shadow as a single statement, in its own transaction. That gives the same result only if the read, on the primary, also saw nothing but committed data as of one moment. Many reads don't: a read after an `INSERT` in the same transaction sees the uncommitted row, and a read under `REPEATABLE READ` sees the snapshot the transaction took at its first statement. Running those alone on the shadow would report differences that aren't there. So the proxy needs to know, for every statement, which transaction it ran in and what ran before it.

## The tracker reads one byte

Postgres reports the session's transaction state in every `ReadyForQuery` message: `I` (idle, no transaction open), `T` (inside a transaction block) or `E` (inside a failed transaction block). The proxy combines that byte with message boundaries and parses no SQL on the hot path ([internal/session/txn.go](../../internal/session/txn.go)).

A **transaction unit** starts at the first statement after a `ReadyForQuery` with status `I` and ends at the next `ReadyForQuery` with status `I`. Each statement record carries its unit ID, its position in the unit and the status before it.

This one rule covers every way a transaction can start and end:

- **An explicit block.** `BEGIN` through `COMMIT` or `ROLLBACK` is one unit: every `ReadyForQuery` in between says `T` or `E`.
- **An implicit transaction in the simple protocol.** A `Query` message runs as one transaction, even when it holds several statements separated by semicolons. Postgres sends one `ReadyForQuery` at its end, so the statements form one unit.
- **An implicit transaction in the extended protocol.** `Parse`, `Bind` and `Execute` messages up to a `Sync` run as one transaction. A pipeline of several `Execute`s before one `Sync` is one unit. A pipeline with a `Sync` after each statement is one unit per statement.
- **A block that spans messages.** `BEGIN` in one `Query`, statements in later ones, `COMMIT` in another: the unit stays open across them because the `ReadyForQuery` after each says `T`.
- **A failure.** After an error, Postgres skips messages up to the next `Sync`, and an explicit block stays in state `E` until `ROLLBACK`. Statements that were skipped produce no result and no record. Statements in state `E` fail on the primary, and the shadow never runs them.

The tracker doesn't parse `BEGIN` and `COMMIT`, because the byte already says whether a transaction is open, whatever SQL opened or closed it. A `COMMIT` inside a string literal doesn't end a unit. `COMMIT AND CHAIN` and a procedure that commits partway through leave the unit open until the session is idle, which can only make the unit longer and the classifier more cautious.

## Which reads are eligible (milestone 2)

The classifier processes each session's records in order and keeps one state per unit.

A unit is **clean** while every statement in it so far is a safe read or a `SET` of a setting on the allowlist or the ignore list. Anything else marks it **dirty** for the rest of the unit: a write, a statement the parser can't classify, `SAVEPOINT`, or a gap in the record sequence numbers (a record the session dropped under backpressure, which may have been a write).

A read is eligible for shadowing only if its unit is clean at that point and the unit runs under `READ COMMITTED`.

## Why prefix reads under `READ COMMITTED` are reproducible

Under `READ COMMITTED`, each statement takes a new snapshot when it starts. A read early in a clean unit has made no changes of its own, so the only data it can see is data other transactions committed before it started. That's exactly what the same read sees in autocommit mode, and what the shadow sees once it has applied the primary's WAL past that point (the gate in [recheck.md](recheck.md)). So a read in a clean prefix can run alone on the shadow, in its own transaction, and a correct shadow returns the same result.

Many frameworks wrap every request in `BEGIN` and `COMMIT` (Django with `ATOMIC_REQUESTS`, Spring with `@Transactional`). If only autocommit reads were eligible, those applications would get almost no coverage. Their typical request reads first and writes later, and the reads before the first write are eligible.

Reads after the first write aren't: they may see the transaction's own uncommitted changes, which the shadow never has.

## Why `REPEATABLE READ` and `SERIALIZABLE` are skipped

Under these levels, every statement in the transaction uses the snapshot taken at its first statement. A read late in the transaction sees the database as of that first statement, which may be seconds earlier. The shadow can't reproduce a snapshot from the past: by the time the job runs, the shadow has applied later commits, and Postgres has no way to ask for an older one. These reads are skipped with reason `isolation`.

The isolation level comes from `BEGIN ISOLATION LEVEL ...` or `SET TRANSACTION ...` when present. Otherwise it comes from the session default, which can be set by `SET default_transaction_isolation`, by startup `options`, or by role, database and server defaults in the catalog, in that order of precedence. A level the classifier can't determine counts as not `READ COMMITTED`, so the read is skipped.

## Evidence

- [internal/session/txn_test.go](../../internal/session/txn_test.go): units from `ReadyForQuery` across simple queries, explicit blocks and failed blocks, and per-session sequence numbers.
- [internal/session/pending_test.go](../../internal/session/pending_test.go): pipelines, errors that skip messages up to `Sync`, and COPY inside the extended protocol.
- Milestone 3 adds an integration test on a workload that wraps every request in `BEGIN` and `COMMIT`: at least 80% of reads before the first write are shadowed, and no read after a write is.
