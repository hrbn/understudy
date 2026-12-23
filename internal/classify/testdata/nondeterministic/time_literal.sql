-- expect: time_literal
SELECT id FROM ledger_entries WHERE created_at > 'today'::date
