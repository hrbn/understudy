-- expect: float_aggregate
-- record: columns=float8
SELECT sum(reading) FROM measurements
