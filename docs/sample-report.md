# Understudy report

Run `20261223T163205Z-c30cc8`: primary 18.7, shadow 19.0, from 2026-12-23 16:32:05 UTC to 2026-12-23 16:47:05 UTC (15m0s).

## Verdict: fail

- **Confirmed mismatch.** At least one read returned different results on the shadow, and a recheck against the primary confirmed the difference.
- **Column shape changed.** At least one read returned columns with a different name or type on the shadow, and `compare.allow_column_shape` doesn't allow the change.

The verdict covers only the reads Understudy shadowed: 104,745 statements, 75.2% of the reads it could have compared. Writes, skipped reads and statements from the warm-up (the first 30s) aren't part of it.

### Warnings

- 2967 shadowed reads in 1 shape returned the same values in a different text form (class representation)

## Coverage

| Reads | Statements |
| --- | ---: |
| Eligible | 139,337 |
| Unknown kind (dropped before classification) | 0 |
| In covered shapes | 113,191 (81.2%) |
| Shadowed | 104,745 (75.2%) |

## Rechecks

36,475 first-pass differences were recheck candidates; 2,202 (6%) ended unverified. Once a shape has a confirmed mismatch, its later candidates aren't rechecked and end as unverified_shape_failing, which doesn't count as unverified.

| Result | Candidates |
| --- | ---: |
| unverified_shape_failing | 34,270 |
| unverified_budget | 2,202 |
| not_reproduced | 1 |
| row_count | 1 |
| value | 1 |

## Confirmed mismatches

3 shapes fail.

### Shape `f92dc070a29b765d`

```sql
SELECT date_trunc($4, booked_at AT TIME ZONE $5) AS month, sum(amount) AS total FROM entries WHERE account_id = $1 AND booked_at >= $2 AND booked_at < $3 GROUP BY 1
```

| Class | Statements |
| --- | ---: |
| unverified_shape_failing | 20,030 |
| representation | 2,967 |
| match | 1,010 |
| unverified_budget | 328 |
| value | 1 |

#### Example: value

The primary returned 1 row; the shadow returned 1 row.

Only on the primary (month, total):

- `<timestamp without time zone #1>`, `<numeric #1>`

Only on the shadow (month, total):

- `<timestamp without time zone #1>`, `<numeric #2>`


### Shape `d818d34b1ded51f6`

```sql
SELECT id, amount FROM entries WHERE id = $1
```

| Class | Statements |
| --- | ---: |
| column_shape | 16,182 |

#### Example: column_shape

| Column | Primary | Shadow |
| --- | --- | --- |
| id | bigint | bigint |
| amount (changed) | numeric(18,6) | numeric(18,2) |

### Shape `c97fca8fd753858a`

```sql
SELECT id, name FROM customers WHERE name BETWEEN $1 AND $2
```

| Class | Statements |
| --- | ---: |
| unverified_shape_failing | 14,240 |
| unverified_budget | 1,874 |
| row_count | 1 |

#### Example: row_count

The primary returned 1,071 rows; the shadow returned 0 rows. The rows below are truncated.

Only on the primary (id, name):

- `<bigint #1>`, `<text #1>`
- `<bigint #2>`, `<text #2>`
- `<bigint #3>`, `<text #3>`
- `<bigint #4>`, `<text #4>`
- `<bigint #5>`, `<text #5>`
- `<bigint #6>`, `<text #6>`
- `<bigint #7>`, `<text #7>`
- `<bigint #8>`, `<text #8>`
- `<bigint #9>`, `<text #9>`
- `<bigint #10>`, `<text #10>`
- `<bigint #11>`, `<text #11>`
- `<bigint #12>`, `<text #12>`
- `<bigint #13>`, `<text #13>`
- `<bigint #14>`, `<text #14>`
- `<bigint #15>`, `<text #15>`
- `<bigint #16>`, `<text #16>`
- `<bigint #17>`, `<text #17>`
- `<bigint #18>`, `<text #18>`
- `<bigint #19>`, `<text #19>`
- `<bigint #20>`, `<text #20>`


## Busiest skipped shapes

| Shape | SQL | Skipped | Reasons |
| --- | --- | ---: | --- |
| `b4ddebe1a16bbd5b` | `INSERT INTO entries (account_id, amount, booked_at) VALUES ($1, $2, now())` | 43,418 | not_select 43,418 |
| `0762b70c9ce07449` | `SELECT id, amount, booked_at FROM entries WHERE account_id = $1 ORDER BY id LIMIT $2` | 26,146 | own_write 26,146 |
| `7bbcde9cfab6c79c` | `commit` | 26,146 | not_select 26,146 |
| `b16b431979fc3e05` | `begin` | 26,146 | not_select 26,146 |
| `1c797707149429a5` | `UPDATE accounts SET currency = $2 WHERE id = $1` | 17,400 | not_select 17,400 |

## Skipped and dropped statements

| Outcome | Reason | Statements |
| --- | --- | ---: |
| skipped | not_select | 113,110 |
| skipped | own_write | 26,146 |
| dropped | breaker_open | 7,884 |
| dropped | lag_exceeded_gate_window | 562 |

252,446 statements were seen after the warm-up: 104,745 shadowed, the rest skipped or dropped. The warm-up saw 7,880.

## Latency

Durations of shadowed statements after the warm-up. Each figure is the upper bound of the histogram bucket holding that quantile.

| Side | Statements | p50 | p99 | p99.9 |
| --- | ---: | ---: | ---: | ---: |
| Primary | 104,745 | ≤ 400µs | ≤ 3.2ms | ≤ 6.4ms |
| Shadow | 104,745 | ≤ 400µs | ≤ 3.2ms | ≤ 6.4ms |

## Load on the primary

Over the whole run, client statements took 4m43s on the primary, and the rechecks' reads took 349ms (0.1% of that); the budget allows 1%. Times are measured by the proxy and include the network round trip.

The proxy's other queries, which the budget doesn't pay for:

| Query | Count | Per second | Time |
| --- | ---: | ---: | ---: |
| catalog | 15 | 0.02 | 274ms |
| sampler | 40,806 | 45.34 | 13.8s |

## Settings

| Key | Value |
| --- | --- |
| `breaker.failure_ratio` | `0.5` |
| `breaker.max_open_period` | `5m0s` |
| `breaker.min_attempts` | `20` |
| `breaker.open_period` | `30s` |
| `breaker.trials` | `5` |
| `breaker.window` | `10s` |
| `catalog.query_timeout` | `5s` |
| `catalog.refresh` | `1m0s` |
| `classify.allowed_functions` | `[]` |
| `classify.cache_entries` | `10000` |
| `classify.denied_views` | `[]` |
| `classify.max_inflight_bytes` | `64MiB` |
| `classify.worker_channel` | `4096` |
| `classify.workers` | `4` |
| `compare.allow_column_shape` | `[]` |
| `compare.canonical_max_value_bytes` | `4KiB` |
| `compare.example_bytes` | `1MiB` |
| `drain.deadline` | `20s` |
| `gate.max_age` | `30s` |
| `gate.max_bytes` | `64MiB` |
| `gate.poll_timeout` | `1s` |
| `gate.progress_poll_interval` | `10ms` |
| `preflight.subscription_poll` | `10s` |
| `recheck.budget_fraction` | `0.01` |
| `recheck.budget_window` | `10s` |
| `recheck.candidate_max_wait` | `1m0s` |
| `recheck.churn_limit` | `5` |
| `recheck.confirm_delay` | `100ms` |
| `recheck.lock_timeout` | `1s` |
| `recheck.max_candidate_bytes` | `64MiB` |
| `recheck.max_rounds` | `3` |
| `recheck.min_timeout` | `10ms` |
| `recheck.pool` | `2` |
| `recheck.timeout_factor` | `4` |
| `report.dir` | `/reports` |
| `report.examples_per_class` | `3` |
| `report.interim_interval` | `1m0s` |
| `report.max_example_bytes` | `32MiB` |
| `report.show_values` | `false` |
| `report.top_n` | `20` |
| `results.max_shapes` | `10000` |
| `run.duration` | `15m0s` |
| `run.max_shadowed` | `0` |
| `run.max_statements` | `0` |
| `run.warmup` | `30s` |
| `session.max_decoded_message` | `1MiB` |
| `session.max_record_bytes` | `64KiB` |
| `settings.allowlist` | `[search_path, TimeZone, DateStyle, IntervalStyle, extra_float_digits, bytea_output, standard_conforming_strings, client_encoding]` |
| `settings.ignore` | `[application_name, client_min_messages, statement_timeout, lock_timeout, idle_in_transaction_session_timeout]` |
| `shadow.lock_timeout` | `1s` |
| `shadow.statement_timeout` | `5s` |
| `shadow.workers` | `8` |
| `verdict.max_unverified_fraction` | `0.1` |
| `verdict.min_coverage` | `0.8` |
| `verdict.min_samples_per_shape` | `20` |
| `wal.idle_sample_interval` | `10s` |
| `wal.sample_interval` | `10ms` |
