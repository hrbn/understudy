package catalog

// The catalog queries (design item 34). Each returns text columns. They need
// Postgres 15 or later, for pg_publication_tables.attnames and rowfilter,
// and read only catalogs that every role can read.

const versionQuery = `SELECT current_setting('server_version_num'), current_database()`

// qualifyNamesQuery empties the connection's search_path, so
// pg_get_viewdef and pg_get_function_sqlbody qualify every name they print.
const qualifyNamesQuery = `SELECT set_config('search_path', '', false)`

// settingsQuery reads the server's values of the named settings. A value
// whose source is a role setting belongs to the catalog role, not to the
// server, so it's left out; pg_db_role_setting gives the overrides.
const settingsQuery = `
SELECT name, setting
FROM pg_settings
WHERE lower(name) = ANY (string_to_array(lower($1), ','))
  AND source NOT IN ('user', 'database user', 'session', 'client')`

const roleSettingsQuery = `
SELECT coalesce(r.rolname, ''), coalesce(d.datname, ''), s.setconfig::text
FROM pg_db_role_setting s
LEFT JOIN pg_roles r ON r.oid = s.setrole
LEFT JOIN pg_database d ON d.oid = s.setdatabase`

// functionsQuery reads every function. The body is read only for LANGUAGE
// sql: pg_get_function_sqlbody for a BEGIN ATOMIC or RETURN body, whose
// prosqlbody is a stored parse tree, and prosrc otherwise.
const functionsQuery = `
SELECT p.oid::text, n.nspname, p.proname, p.provolatile, p.prokind, p.prorettype::text, l.lanname,
       CASE WHEN l.lanname <> 'sql' THEN NULL
            WHEN p.prosqlbody IS NOT NULL THEN pg_get_function_sqlbody(p.oid)
            ELSE p.prosrc END,
       (p.prosqlbody IS NOT NULL)::text
FROM pg_proc p
JOIN pg_namespace n ON n.oid = p.pronamespace
JOIN pg_language l ON l.oid = p.prolang`

const operatorsQuery = `
SELECT n.nspname, o.oprname, o.oprcode::oid::text
FROM pg_operator o
JOIN pg_namespace n ON n.oid = o.oprnamespace`

// relationsQuery reads the relation kinds the classifier looks at. View
// definitions are read only outside the system schemas, which the
// classifier skips anyway.
const relationsQuery = `
SELECT c.oid::text, n.nspname, c.relname, c.relkind, c.relpersistence, c.relrowsecurity::text,
       CASE WHEN c.relkind = 'v' AND n.nspname NOT IN ('pg_catalog', 'information_schema')
            THEN pg_get_viewdef(c.oid) END
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'v', 'm', 'p', 'f', 'S')`

const inheritsQuery = `SELECT inhparent::text, inhrelid::text FROM pg_inherits`

const publicationQuery = `SELECT pubviaroot::text FROM pg_publication WHERE pubname = $1`

// publishedTablesQuery lists the publication's tables. A table counts as
// partial when it has a row filter or when a column the subscriber would
// receive (not dropped, not generated) is missing from its column list.
const publishedTablesQuery = `
SELECT c.oid::text,
       (pt.rowfilter IS NOT NULL OR EXISTS (
          SELECT 1 FROM pg_attribute a
          WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
            AND NOT (a.attname = ANY (pt.attnames))))::text
FROM pg_publication_tables pt
JOIN pg_namespace n ON n.nspname = pt.schemaname
JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename
WHERE pt.pubname = $1`

// uniqueKeysQuery lists, for each table outside the system schemas, the key
// columns of each valid, non-partial unique index on plain columns whose key
// columns are all NOT NULL. INCLUDE columns aren't key columns.
const uniqueKeysQuery = `
SELECT i.indrelid::text, string_agg(a.attname, ',' ORDER BY k.position)
FROM pg_index i
JOIN pg_class c ON c.oid = i.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
CROSS JOIN LATERAL unnest((i.indkey::int2[])[0:i.indnkeyatts - 1]) WITH ORDINALITY AS k(attnum, position)
JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
WHERE i.indisunique AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL
  AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
GROUP BY i.indexrelid, i.indrelid
HAVING bool_and(a.attnotnull)`

const typesQuery = `
SELECT t.oid::text, n.nspname, t.typname, (t.typtype = 'c')::text, t.typelem::text
FROM pg_type t
JOIN pg_namespace n ON n.oid = t.typnamespace
WHERE t.oid >= 16384`

const formatTypeQuery = `SELECT format_type($1::oid, $2::int)`

const resolveColumnQuery = `
SELECT c.oid::text, a.attnum::text, format_type(a.atttypid, a.atttypmod)
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3 AND a.attnum > 0 AND NOT a.attisdropped`
