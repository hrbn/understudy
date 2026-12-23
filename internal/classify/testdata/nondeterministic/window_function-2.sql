-- expect: window_function
SELECT account_id, sum(amount) OVER (ORDER BY account_id) FROM ledger_entries
