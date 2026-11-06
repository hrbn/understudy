-- bench_read: 100,000 rows of 10 columns, for read-mix.sql (design item 86).
CREATE TABLE bench_read (
    id          int8 PRIMARY KEY,
    account     int4 NOT NULL,
    branch      int4 NOT NULL,
    teller      int4 NOT NULL,
    quantity    int4 NOT NULL,
    amount      numeric(12,2) NOT NULL,
    fee         numeric(12,2) NOT NULL,
    reference   text NOT NULL,
    description text NOT NULL,
    booked_at   timestamptz NOT NULL
);

INSERT INTO bench_read
SELECT n,
       n % 1000,
       n % 10,
       n % 100,
       (n * 7) % 500,
       round((n % 100000) / 100.0, 2),
       round((n % 997) / 100.0, 2),
       lpad(to_hex(n), 20, '0'),
       rpad('row ' || n, 20, '.'),
       timestamptz '2026-01-01 00:00:00+00' + n * interval '1 minute'
FROM generate_series(1, 100000) AS n;

ANALYZE bench_read;
