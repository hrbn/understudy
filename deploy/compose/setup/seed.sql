-- Seed data for the demo ledger, run on the primary after schema.sql.
--
-- Sizes are psql variables so tests can load less:
--   psql -v customers=2000 -v accounts=4000 -v entries=50000 -f seed.sql
-- The defaults are the demo's: 10,000 customers, 20,000 accounts and
-- 1,000,000 entries over the last 12 months.
\if :{?customers}
\else
\set customers 10000
\endif
\if :{?accounts}
\else
\set accounts 20000
\endif
\if :{?entries}
\else
\set entries 1000000
\endif

-- Repeatable data for a given size.
SELECT setseed(0.42);

-- Surnames mix case and accents, so their order differs between the C and
-- en-US-x-icu collations (planted defect 2): in C every capitalized name
-- sorts before every lowercase one, and accented capitals sort after z.
INSERT INTO customers (id, name, created_at)
SELECT id,
       (ARRAY['adams', 'Baker', 'carter', 'Dubois', 'Ébert', 'fischer', 'Garcia', 'hughes',
              'Ito', 'jensen', 'Kowalski', 'lopez', 'Müller', 'nakamura', 'Olsen', 'perez',
              'Quinn', 'rossi', 'Schmidt', 'tanaka', 'Ueda', 'vargas', 'Weber', 'xu',
              'Yamada', 'zimmer', 'Østergaard', 'álvarez'])[1 + (id % 28)] || ' ' || id,
       now() - (id % 730) * interval '1 day'
FROM generate_series(1, :customers) AS id;

INSERT INTO accounts (id, customer_id, currency)
SELECT id,
       1 + ((id - 1) % :customers),
       (ARRAY['USD', 'EUR', 'GBP', 'JPY'])[1 + (id % 4)]
FROM generate_series(1, :accounts) AS id;

-- Half of the amounts have sub-cent digits (planted defect 1).
INSERT INTO entries (account_id, amount, booked_at)
SELECT 1 + floor(random() * :accounts)::int8,
       CASE WHEN n % 2 = 0
            THEN round((random() * 2000 - 1000)::numeric, 6)
            ELSE round((random() * 2000 - 1000)::numeric, 2)
       END,
       now() - random() * interval '365 days'
FROM generate_series(1, :entries) AS n;

ANALYZE customers;
ANALYZE accounts;
ANALYZE entries;
