-- expect: nondeterministic_aggregate
SELECT account_id, array_agg(amount) FROM ledger_entries GROUP BY account_id
