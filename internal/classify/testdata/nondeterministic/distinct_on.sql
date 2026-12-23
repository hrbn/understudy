-- expect: distinct_on
SELECT DISTINCT ON (account_id) account_id, amount FROM ledger_entries ORDER BY account_id
