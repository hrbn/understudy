-- expect: after_write
-- record: results=2
INSERT INTO accounts (id) VALUES (7); SELECT id FROM accounts
