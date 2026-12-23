-- Schema for the milestone 2 shadow path tests (shadow_path_test.go),
-- loaded on the primary and the shadow. The pgbench tables are created here
-- so replication carries their rows; the test fills them on the primary at
-- scale 10.
CREATE TABLE pgbench_branches (
    bid      int PRIMARY KEY,
    bbalance int,
    filler   char(88)
);
CREATE TABLE pgbench_tellers (
    tid      int PRIMARY KEY,
    bid      int,
    tbalance int,
    filler   char(84)
);
CREATE TABLE pgbench_accounts (
    aid      int PRIMARY KEY,
    bid      int,
    abalance int,
    filler   char(84)
);
-- pgbench gives history no key; the publication publishes updates and
-- deletes, so it needs a replica identity for preflight to pass.
CREATE TABLE pgbench_history (
    tid    int,
    bid    int,
    aid    int,
    delta  int,
    mtime  timestamp,
    filler char(22)
);
ALTER TABLE pgbench_history REPLICA IDENTITY FULL;

-- G5 enforcement targets: a volatile function that writes, a sequence and
-- an updatable view.
CREATE FUNCTION record_visit() RETURNS int VOLATILE LANGUAGE sql
AS 'INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES (1, 1, 1, 0, now()) RETURNING 1';
CREATE SEQUENCE visit_ids;
CREATE VIEW recent_history AS SELECT * FROM pgbench_history;
