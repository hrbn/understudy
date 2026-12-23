-- expect: denied_function
SELECT id FROM ledger_entries WHERE created_at > now() - interval '1 day'
