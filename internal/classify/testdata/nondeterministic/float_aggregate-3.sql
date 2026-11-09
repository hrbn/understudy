-- expect: float_aggregate
-- record: columns=numeric
SELECT sum(reading)::numeric FROM measurements
