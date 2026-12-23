-- expect: limit_not_unique
SELECT id FROM (SELECT id FROM accounts LIMIT 5) recent
