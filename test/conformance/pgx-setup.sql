-- What pgx's tests expect in their database: the part of pgx's
-- testsetup/postgresql_setup.sql that applies to one SCRAM connection.
-- The extra login roles for md5, client-certificate and OAuth tests aren't
-- created, so pgx skips those tests (their connection strings are unset).
CREATE EXTENSION hstore;
CREATE EXTENSION ltree;
CREATE DOMAIN uint64 AS numeric(20,0);
-- Used by a test of aclitem formatting; aclitems can only name roles that
-- exist.
CREATE USER " tricky, ' } "" \\ test user " SUPERUSER PASSWORD 'secret';
