-- Creates Understudy's roles on the primary. Run as a superuser:
--
--   psql -v ON_ERROR_STOP=1 -v pub=<publication> -f roles-primary.sql
--
-- Passwords come from UNDERSTUDY_RECHECK_PASSWORD, UNDERSTUDY_CATALOG_PASSWORD
-- and UNDERSTUDY_REPL_PASSWORD, so this file holds no secrets. The script can
-- be run again: it creates missing roles and re-applies passwords and grants.
-- Grants cover the tables the publication has now; run it again after adding
-- tables to the publication.

\if :{?pub}
\else
  \warn 'Set the publication name with -v pub=<publication>.'
  DO $$ BEGIN RAISE EXCEPTION 'pub is not set'; END $$;
\endif

\getenv recheck_password UNDERSTUDY_RECHECK_PASSWORD
\getenv catalog_password UNDERSTUDY_CATALOG_PASSWORD
\getenv repl_password UNDERSTUDY_REPL_PASSWORD

\if :{?recheck_password}
\else
  DO $$ BEGIN RAISE EXCEPTION 'UNDERSTUDY_RECHECK_PASSWORD is not set'; END $$;
\endif
\if :{?catalog_password}
\else
  DO $$ BEGIN RAISE EXCEPTION 'UNDERSTUDY_CATALOG_PASSWORD is not set'; END $$;
\endif
\if :{?repl_password}
\else
  DO $$ BEGIN RAISE EXCEPTION 'UNDERSTUDY_REPL_PASSWORD is not set'; END $$;
\endif

SELECT count(*) = 1 AS publication_exists FROM pg_publication WHERE pubname = :'pub' \gset
\if :publication_exists
\else
  DO $$ BEGIN RAISE EXCEPTION 'the publication named by -v pub does not exist'; END $$;
\endif

SET password_encryption = 'scram-sha-256';

SELECT format('CREATE ROLE %I', role_name)
FROM unnest(ARRAY['understudy_recheck', 'understudy_catalog', 'understudy_repl']) AS role_name
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = role_name)
\gexec

-- None of the roles may write or skip row-level security.
ALTER ROLE understudy_recheck LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'recheck_password';
ALTER ROLE understudy_catalog LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'catalog_password';
ALTER ROLE understudy_repl LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD :'repl_password';

ALTER ROLE understudy_recheck SET default_transaction_read_only = on;
ALTER ROLE understudy_catalog SET default_transaction_read_only = on;

-- Remove memberships that would let a role write data or signal backends.
SELECT format('REVOKE %I FROM %I', granted.rolname, member.rolname)
FROM pg_auth_members AS membership
JOIN pg_roles AS granted ON granted.oid = membership.roleid
JOIN pg_roles AS member ON member.oid = membership.member
WHERE member.rolname IN ('understudy_recheck', 'understudy_catalog', 'understudy_repl')
  AND granted.rolname IN ('pg_write_all_data', 'pg_signal_backend')
\gexec

-- Published tables: understudy_repl copies them during table sync, and
-- understudy_recheck runs confirming reads against them.
SELECT format('GRANT USAGE ON SCHEMA %I TO understudy_recheck, understudy_repl', schemaname)
FROM (SELECT DISTINCT schemaname FROM pg_publication_tables WHERE pubname = :'pub') AS published_schemas
\gexec

SELECT format('GRANT SELECT ON %I.%I TO understudy_recheck, understudy_repl', schemaname, tablename)
FROM pg_publication_tables WHERE pubname = :'pub'
\gexec

-- Views and functions in the published tables' schemas, so application
-- queries that use them don't fail with 42501. Views and functions in other
-- schemas need the same grants to understudy_recheck and understudy_shadow.
SELECT format('GRANT SELECT ON %I.%I TO understudy_recheck', schemaname, viewname)
FROM pg_views
WHERE schemaname IN (SELECT schemaname FROM pg_publication_tables WHERE pubname = :'pub')
\gexec

SELECT format('GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA %I TO understudy_recheck', schemaname)
FROM (SELECT DISTINCT schemaname FROM pg_publication_tables WHERE pubname = :'pub') AS published_schemas
\gexec
