-- 100 consecutive rows by key (design item 86).
\set start random(1, 99901)
SELECT * FROM bench_read WHERE id BETWEEN :start AND :start + 99;
