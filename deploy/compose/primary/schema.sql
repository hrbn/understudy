-- The demo ledger on the primary. deploy/compose/shadow/schema.sql is the
-- shadow's copy, with planted defects 1 and 2.
CREATE TABLE customers (
    id         int8 PRIMARY KEY,
    name       text COLLATE "C" NOT NULL,
    created_at timestamptz NOT NULL
);

CREATE TABLE accounts (
    id          int8 PRIMARY KEY,
    customer_id int8 NOT NULL REFERENCES customers,
    currency    char(3) NOT NULL
);

CREATE TABLE entries (
    id         int8 GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id int8 NOT NULL REFERENCES accounts,
    amount     numeric(18,6) NOT NULL,
    booked_at  timestamptz NOT NULL
);
CREATE INDEX entries_account_booked ON entries (account_id, booked_at);
