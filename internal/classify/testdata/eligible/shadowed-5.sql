-- expect: shadowed
SELECT a.id, count(*) FROM accounts a JOIN ledger_entries e ON e.account_id = a.id GROUP BY a.id
