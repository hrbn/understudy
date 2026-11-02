-- Creates Understudy's roles on the shadow. Run as a superuser, after the
-- subscription exists:
--
--   psql -v ON_ERROR_STOP=1 -v sub=<subscription> -f roles-shadow.sql
--
-- Passwords come from UNDERSTUDY_SHADOW_PASSWORD and
-- UNDERSTUDY_CATALOG_PASSWORD, so this file holds no secrets. The script can
-- be run again: it creates missing roles and re-applies passwords and grants.

\if :{?sub}
\else
  \warn 'Set the subscription name with -v sub=<subscription>.'
  DO $$ BEGIN RAISE EXCEPTION 'sub is not set'; END $$;
\endif

\getenv shadow_password UNDERSTUDY_SHADOW_PASSWORD
\getenv catalog_password UNDERSTUDY_CATALOG_PASSWORD

\if :{?shadow_password}
\else
  DO $$ BEGIN RAISE EXCEPTION 'UNDERSTUDY_SHADOW_PASSWORD is not set'; END $$;
\endif
\if :{?catalog_password}
\else
  DO $$ BEGIN RAISE EXCEPTION 'UNDERSTUDY_CATALOG_PASSWORD is not set'; END $$;
\endif

SELECT count(*) = 1 AS subscription_exists FROM pg_subscription WHERE subname = :'sub' \gset
\if :subscription_exists
\else
  DO $$ BEGIN RAISE EXCEPTION 'the subscription named by -v sub does not exist'; END $$;
\endif

SET password_encryption = 'scram-sha-256';

SELECT format('CREATE ROLE %I', role_name)
FROM unnest(ARRAY['understudy_shadow', 'understudy_catalog']) AS role_name
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = role_name)
\gexec

ALTER ROLE understudy_shadow LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'shadow_password';
ALTER ROLE understudy_catalog LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'catalog_password';

ALTER ROLE understudy_shadow SET default_transaction_read_only = on;
ALTER ROLE understudy_catalog SET default_transaction_read_only = on;

SELECT format('REVOKE %I FROM %I', granted.rolname, member.rolname)
FROM pg_auth_members AS membership
JOIN pg_roles AS granted ON granted.oid = membership.roleid
JOIN pg_roles AS member ON member.oid = membership.member
WHERE member.rolname IN ('understudy_shadow', 'understudy_catalog')
  AND granted.rolname IN ('pg_write_all_data', 'pg_signal_backend')
\gexec

-- The subscribed tables, found through pg_subscription_rel.
CREATE TEMPORARY VIEW understudy_subscribed AS
SELECT namespace.nspname AS schemaname, class.relname AS tablename
FROM pg_subscription_rel AS subscribed
JOIN pg_subscription AS subscription ON subscription.oid = subscribed.srsubid
JOIN pg_class AS class ON class.oid = subscribed.srrelid
JOIN pg_namespace AS namespace ON namespace.oid = class.relnamespace
WHERE subscription.subname = :'sub';

SELECT format('GRANT USAGE ON SCHEMA %I TO understudy_shadow', schemaname)
FROM (SELECT DISTINCT schemaname FROM understudy_subscribed) AS subscribed_schemas
\gexec

SELECT format('GRANT SELECT ON %I.%I TO understudy_shadow', schemaname, tablename)
FROM understudy_subscribed
\gexec

SELECT format('GRANT SELECT ON %I.%I TO understudy_shadow', schemaname, viewname)
FROM pg_views
WHERE schemaname IN (SELECT schemaname FROM understudy_subscribed)
\gexec

SELECT format('GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA %I TO understudy_shadow', schemaname)
FROM (SELECT DISTINCT schemaname FROM understudy_subscribed) AS subscribed_schemas
\gexec
