-- expect: shadowed
SELECT id FROM accounts WHERE id = 1 AND id + 1 > 0 AND lower('A') LIKE 'a'
