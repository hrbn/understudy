# Understudy report

Run `20261222T090000Z-4f9a1c`: primary 18.1, shadow 19.0, from 2026-12-22 09:00:00 UTC to 2026-12-22 10:10:00 UTC (1h10m0s).

## Verdict: fail

- **Confirmed mismatch.** At least one read returned different results on the shadow, and a recheck against the primary confirmed the difference.
- **Column shape changed.** At least one read returned columns with a different name or type on the shadow, and `compare.allow_column_shape` doesn't allow the change.

The verdict covers only the reads Understudy shadowed: 490 statements, 97.6% of the reads it could have compared. Writes, skipped reads and statements from the warm-up (the first 10m0s) aren't part of it.

### Warnings

- synchronous_standby_names is set on the primary; the recheck's one-round argument doesn't hold

## Coverage

| Reads | Statements |
| --- | ---: |
| Eligible | 498 |
| Unknown kind (dropped before classification) | 4 |
| In covered shapes | 498 (99.2%) |
| Shadowed | 490 (97.6%) |

## Rechecks

3 first-pass differences were recheck candidates; 1 (33.3%) ended unverified. Once a shape has a confirmed mismatch, its later candidates aren't rechecked and end as unverified_shape_failing, which doesn't count as unverified.

| Result | Candidates |
| --- | ---: |
| not_reproduced | 1 |
| unverified_budget | 1 |
| value | 1 |

## Confirmed mismatches

2 shapes fail.

### Shape `a1b2c3d4e5f60718`

```sql
SELECT id, balance FROM accounts WHERE owner = $1
```

| Class | Statements |
| --- | ---: |
| match | 57 |
| not_reproduced | 1 |
| unverified_budget | 1 |
| value | 1 |

#### Example: value

The primary returned 3 rows; the shadow returned 3 rows.

Only on the primary (id, balance):

- `<integer #2>`, `<numeric(18,2) #2>`

Only on the shadow (id, balance):

- `<integer #2>`, `<numeric(18,2) #3>`


### Shape `0f1e2d3c4b5a6978`

```sql
SELECT id, amount FROM payments WHERE id = $1
```

| Class | Statements |
| --- | ---: |
| column_shape | 30 |

#### Example: column_shape

| Column | Primary | Shadow |
| --- | --- | --- |
| id | integer | integer |
| amount (changed) | numeric(18,6) | numeric(18,2) |

## Busiest skipped shapes

| Shape | SQL | Skipped | Reasons |
| --- | --- | ---: | --- |
| `99aa88bb77cc66dd` | `SELECT * FROM audit_log ORDER BY at` | 25 | cursor 25 |
| `1234567890abcdef` | `SELECT name FROM plans WHERE id = $1` | 2 | primary_failed 2 |

## Skipped and dropped statements

| Outcome | Reason | Statements |
| --- | --- | ---: |
| skipped | cursor | 25 |
| skipped | primary_failed | 2 |
| dropped | breaker_open | 6 |
| dropped | classifier_backlog | 4 |

527 statements were seen after the warm-up: 490 shadowed, the rest skipped or dropped. The warm-up saw 1.

## Latency

Durations of shadowed statements after the warm-up. Each figure is the upper bound of the histogram bucket holding that quantile.

| Side | Statements | p50 | p99 | p99.9 |
| --- | ---: | ---: | ---: | ---: |
| Primary | 490 | ≤ 800µs | ≤ 800µs | ≤ 800µs |
| Shadow | 490 | ≤ 800µs | ≤ 1.6ms | ≤ 1.6ms |

## Load on the primary

Over the whole run, client statements took 1m52s on the primary, and the rechecks' reads took 830ms (0.7% of that); the budget allows 1%. Times are measured by the proxy and include the network round trip.

The proxy's other queries, which the budget doesn't pay for:

| Query | Count | Per second | Time |
| --- | ---: | ---: | ---: |
| catalog | 140 | 0.03 | 2.1s |
| sampler | 252,000 | 60.00 | 1m1s |

## Settings

| Key | Value |
| --- | --- |
| `classify.denied_views` | `[app.sessions]` |
| `recheck.budget_fraction` | `0.01` |
| `run.warmup` | `10m0s` |
