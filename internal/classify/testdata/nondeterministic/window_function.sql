-- expect: window_function
SELECT id, row_number() OVER () FROM accounts
