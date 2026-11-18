-- Schema for the milestone 3 end-to-end recheck test (recheck_proxy_test.go)
-- on the primary. m3_shadow.sql is the shadow's copy, with payments.amount
-- narrowed.
CREATE TABLE accounts (
    id      int PRIMARY KEY,
    owner   int NOT NULL,
    balance numeric(18,6) NOT NULL
);
CREATE TABLE payments (
    id     int PRIMARY KEY,
    amount numeric(18,6) NOT NULL
);
-- Rewritten by the test's writer during the run, so its first-pass
-- differences are only lag.
CREATE TABLE counters (
    id    int PRIMARY KEY,
    value bigint NOT NULL
);
