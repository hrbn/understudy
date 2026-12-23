-- expect: tablesample
SELECT id FROM accounts TABLESAMPLE SYSTEM (10)
