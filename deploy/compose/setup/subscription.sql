-- The demo subscription on the shadow. It connects to the primary as
-- understudy_repl over TLS; the password comes from psql variable
-- repl_password, set by setup.sh.
SELECT format(
    'CREATE SUBSCRIPTION understudy_sub CONNECTION %L PUBLICATION understudy_pub',
    format('host=primary port=5432 dbname=%s user=understudy_repl password=%s sslmode=verify-full sslrootcert=/certs/ca.pem',
           current_database(), :'repl_password')
) AS create_subscription \gset
:create_subscription;
