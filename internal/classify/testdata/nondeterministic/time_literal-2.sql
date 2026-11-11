-- expect: time_literal
-- record: param=now
SELECT id FROM ledger_entries WHERE created_at > $1
