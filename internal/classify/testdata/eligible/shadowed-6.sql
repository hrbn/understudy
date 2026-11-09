-- expect: shadowed
SELECT e.account_id, e.entry_number FROM ledger_entries e ORDER BY e.entry_number, e.account_id LIMIT 5 OFFSET 5
