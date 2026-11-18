-- The role the load generator connects as, through the proxy. The G5 check
-- compares the proxy's primary time with this role's.
SET password_encryption = 'scram-sha-256';
SELECT format('CREATE ROLE ledger LOGIN PASSWORD %L', :'ledger_password') AS create_role \gset
:create_role;
GRANT SELECT, INSERT, UPDATE ON customers, accounts, entries TO ledger;
GRANT USAGE ON SEQUENCE entries_id_seq TO ledger;
