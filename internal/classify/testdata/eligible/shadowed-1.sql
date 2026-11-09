-- expect: shadowed
-- record: param=7
SELECT id FROM accounts WHERE id = $1
