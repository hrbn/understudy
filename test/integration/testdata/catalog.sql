-- Catalog loader test schema (internal/catalog/catalog_test.go), applied to
-- the primary and the shadow. The test creates the publication it reads,
-- catalog_pub, on the primary.

-- Unique keys: the primary key and the (owner, region) index count. email
-- is nullable, and the partial and expression indexes don't count. The
-- INCLUDE column isn't a key column.
CREATE TABLE accounts (
    id      bigint PRIMARY KEY,
    email   text UNIQUE,
    owner   text NOT NULL,
    region  text NOT NULL
);
CREATE UNIQUE INDEX accounts_owner_region ON accounts (owner, region) INCLUDE (email);
CREATE UNIQUE INDEX accounts_eu_owner ON accounts (owner) WHERE region = 'eu';
CREATE UNIQUE INDEX accounts_lower_owner ON accounts (lower(owner));

CREATE TABLE secrets (id int PRIMARY KEY, value text);
ALTER TABLE secrets ENABLE ROW LEVEL SECURITY;

-- Published with a row filter.
CREATE TABLE filtered (id int PRIMARY KEY, kind text);
-- Published with a column list narrower than the table.
CREATE TABLE narrow (id int PRIMARY KEY, visible text, hidden text);
-- Published with a column list naming every column.
CREATE TABLE listed (id int PRIMARY KEY, name text);
-- Published in full; the generated column isn't sent to subscribers.
CREATE TABLE wide (id int PRIMARY KEY, name text, doubled int GENERATED ALWAYS AS (id * 2) STORED);
CREATE TABLE unpublished (id int PRIMARY KEY);

-- Published through its root.
CREATE TABLE events (id int, created date, PRIMARY KEY (id, created)) PARTITION BY RANGE (created);
CREATE TABLE events_2025 PARTITION OF events FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');

CREATE TABLE prices (id int PRIMARY KEY, amount numeric(18, 2) NOT NULL);

-- Overloads with different volatility.
CREATE FUNCTION score(int) RETURNS int IMMUTABLE LANGUAGE sql AS 'SELECT $1 * 2';
CREATE FUNCTION score(text) RETURNS int VOLATILE LANGUAGE sql AS 'SELECT length($1)';

-- Bodies stored as parse trees.
CREATE FUNCTION account_count() RETURNS bigint STABLE LANGUAGE sql
BEGIN ATOMIC
    SELECT count(*) FROM accounts;
END;
CREATE FUNCTION double_it(value int) RETURNS int IMMUTABLE LANGUAGE sql RETURN value * 2;

CREATE FUNCTION constant_one() RETURNS int STABLE LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$;

CREATE VIEW account_emails AS SELECT id, email FROM accounts;

CREATE TYPE money_amount AS (amount numeric(18, 2), currency text);
