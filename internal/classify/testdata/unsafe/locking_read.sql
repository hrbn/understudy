-- expect: locking_read
SELECT id FROM accounts WHERE id = 1 FOR UPDATE
