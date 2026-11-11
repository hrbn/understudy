-- expect: locking_read
SELECT id FROM accounts FOR SHARE SKIP LOCKED
