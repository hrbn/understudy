-- expect: float_aggregate
-- record: columns=text
SELECT sensor FROM measurements GROUP BY sensor HAVING avg(reading) > 0
