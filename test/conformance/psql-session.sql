-- A psql session for the conformance set. Run through psql 18 or later,
-- which \startpipeline, \sendpipeline and \parse need. conformance_test.go
-- runs it directly against the primary and through the proxy, and requires
-- the same output from both (after replacing backend PIDs).
\set ON_ERROR_STOP 1
\pset pager off

-- Several statements in one Query message.
SELECT 'multi' AS a \; SELECT 'statement' AS b \; SELECT 1 + 1 AS c;

-- \copy in and out.
CREATE TEMP TABLE conformance_items (id int PRIMARY KEY, label text);
\copy conformance_items FROM '/conformance/items.csv' WITH (FORMAT csv)
\copy (SELECT id, label FROM conformance_items ORDER BY id) TO '/tmp/items-out.csv' WITH (FORMAT csv)
CREATE TEMP TABLE conformance_items_copy (LIKE conformance_items);
\copy conformance_items_copy FROM '/tmp/items-out.csv' WITH (FORMAT csv)
SELECT count(*) AS copied, count(*) FILTER (WHERE label IS NULL) AS null_labels FROM conformance_items_copy;
SELECT NOT EXISTS (SELECT * FROM conformance_items EXCEPT SELECT * FROM conformance_items_copy)
   AND NOT EXISTS (SELECT * FROM conformance_items_copy EXCEPT SELECT * FROM conformance_items) AS round_trip_equal;

-- A COPY that fails partway: the error ends the COPY and the session goes on.
\set ON_ERROR_STOP 0
\copy conformance_items FROM '/conformance/items.csv' WITH (FORMAT csv)
\set ON_ERROR_STOP 1
SELECT count(*) AS after_failed_copy FROM conformance_items;

-- LISTEN and NOTIFY: psql prints the notification after the next command.
LISTEN conformance_channel;
NOTIFY conformance_channel, 'hello';
SELECT 'after notify' AS marker;
UNLISTEN *;

-- SQL-level prepared statements.
PREPARE item_label(int) AS SELECT label FROM conformance_items WHERE id = $1;
EXECUTE item_label(2);
DEALLOCATE item_label;

-- Protocol-level prepared statements.
SELECT label FROM conformance_items WHERE id = $1 \parse item_by_id
\bind_named item_by_id 3 \g
\bind_named item_by_id 1 \g
\close_prepared item_by_id

-- An error in the middle of a pipeline: the statements after it up to the
-- sync are skipped, and the pipeline continues after the sync.
\set ON_ERROR_STOP 0
\startpipeline
SELECT $1 AS first \bind 'one' \sendpipeline
SELECT 1 / 0 AS failing \bind \sendpipeline
SELECT $1 AS skipped \bind 'two' \sendpipeline
\syncpipeline
SELECT $1 AS after_sync \bind 'three' \sendpipeline
\endpipeline
\set ON_ERROR_STOP 1

-- A transaction that commits and one that rolls back.
BEGIN;
INSERT INTO conformance_items VALUES (10, 'committed');
COMMIT;
BEGIN;
INSERT INTO conformance_items VALUES (11, 'rolled back');
ROLLBACK;
SELECT id, label FROM conformance_items WHERE id >= 10 ORDER BY id;

SELECT 'done' AS result;
