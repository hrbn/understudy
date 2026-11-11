-- expect: nondeterministic_aggregate
SELECT string_agg(note, ',' ORDER BY note) FROM ledger_entries
