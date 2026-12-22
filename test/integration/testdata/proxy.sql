-- Schema for the milestone 1 proxy tests (proxy_test.go). Loaded on the
-- primary and the shadow, so replication of the drain test's inserts works.
CREATE TABLE drain_ids (
    id     bigint PRIMARY KEY,
    client integer NOT NULL
);
