-- Milestone 0 harness schema, applied to the primary and the shadow before
-- replication starts. Tables only: the harness seeds the primary afterwards,
-- and replication carries the rows.

-- Point updates by the writer; point and range reads by the reader. Rows with
-- id above the writer's range are never written, and one of them is the
-- planted-change row.
CREATE TABLE ledger (
    id          bigint PRIMARY KEY,
    account_id  bigint NOT NULL,
    amount      numeric(18, 6) NOT NULL,
    version     bigint NOT NULL DEFAULT 0,
    updated_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ledger_account ON ledger (account_id);

-- Inserted as pending, then marked done a little later, so counts by status
-- rise and fall: the change-and-change-back case.
CREATE TABLE queue (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    status      text NOT NULL,
    payload     text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX queue_status ON queue (status);

-- Rows with increasing ids for the never-ahead check: the writer records
-- pg_current_wal_insert_lsn() after each commit.
CREATE TABLE probe (
    id          bigint PRIMARY KEY,
    written_at  timestamptz NOT NULL DEFAULT now()
);

-- Updated in full every 25th probe, so that transaction streams.
CREATE TABLE bulk (
    id       bigint PRIMARY KEY,
    counter  bigint NOT NULL,
    filler   text NOT NULL
);
