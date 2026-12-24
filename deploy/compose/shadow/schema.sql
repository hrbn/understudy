-- The demo ledger on the shadow, with two planted defects:
--
--   defect 1: entries.amount is numeric(18,2), so sub-cent amounts are
--             rounded as they replicate.
--   defect 2: customers.name uses the ICU collation en-US-x-icu, where the
--             primary uses C, so a range query on names returns other rows.
--
-- Defect 3 (a missing index) comes with latency comparison in milestone 4.
-- Defect 4 (paused replication) is injected at run time by
-- scripts/pause-replication.sh.
CREATE TABLE customers (
    id         int8 PRIMARY KEY,
    name       text COLLATE "en-US-x-icu" NOT NULL,
    created_at timestamptz NOT NULL
);

CREATE TABLE accounts (
    id          int8 PRIMARY KEY,
    customer_id int8 NOT NULL REFERENCES customers,
    currency    char(3) NOT NULL
);

-- The shadow's identity column only receives replicated values, so it isn't
-- an identity column here.
CREATE TABLE entries (
    id         int8 PRIMARY KEY,
    account_id int8 NOT NULL REFERENCES accounts,
    amount     numeric(18,2) NOT NULL,
    booked_at  timestamptz NOT NULL
);
CREATE INDEX entries_account_booked ON entries (account_id, booked_at);
