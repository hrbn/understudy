-- expect: shadowed
SELECT id, rank() OVER (ORDER BY id) FROM accounts
