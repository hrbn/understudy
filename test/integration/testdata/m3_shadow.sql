-- The shadow's copy of m3.sql. payments.amount is numeric(18,2), planted
-- defect 1 of the design: replication rounds the amounts, and the column's
-- type modifier differs from the primary's.
CREATE TABLE accounts (
    id      int PRIMARY KEY,
    owner   int NOT NULL,
    balance numeric(18,6) NOT NULL
);
CREATE TABLE payments (
    id     int PRIMARY KEY,
    amount numeric(18,2) NOT NULL
);
CREATE TABLE counters (
    id    int PRIMARY KEY,
    value bigint NOT NULL
);
