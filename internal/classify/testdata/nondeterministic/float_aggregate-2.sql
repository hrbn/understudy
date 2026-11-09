-- expect: float_aggregate
-- record: columns=float8
SELECT avg(reading) FROM measurements
