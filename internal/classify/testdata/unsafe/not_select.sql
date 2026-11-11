-- expect: not_select
WITH moved AS (DELETE FROM accounts WHERE id = 1 RETURNING id) SELECT id FROM moved
