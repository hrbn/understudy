-- expect: limit_not_unique
SELECT a.id FROM accounts a JOIN ledger_entries e ON e.account_id = a.id ORDER BY a.id LIMIT 1
