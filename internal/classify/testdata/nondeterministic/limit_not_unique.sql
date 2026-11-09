-- expect: limit_not_unique
SELECT id FROM ledger_entries ORDER BY account_id LIMIT 10
