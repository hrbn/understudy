package config

// Entry is one row of the defaults table: a dotted key, its default in YAML
// syntax, and a description. cmd/genconfigref renders this table into the
// operator guide, and Default decodes it, so there is one place for each
// default.
type Entry struct {
	Key         string
	Default     string
	Description string
}

// Defaults is the defaults table (design item 10).
var Defaults = []Entry{
	{"listen", ":6432", "Client-facing listen address."},
	{"admin_listen", "127.0.0.1:9187", "Admin HTTP address for /metrics, /healthz, /readyz and /debug/pprof."},

	{"gate.max_bytes", "64MiB", "Bound on bytes held by shadow jobs in the gate and the ready queue."},
	{"gate.max_age", "30s", "A job at the head of the gate older than this is dropped with lag_exceeded_gate_window."},
	{"gate.progress_poll_interval", "10ms", "How often the progress source is polled while jobs wait. The subscription source runs on the shadow, so this costs the primary nothing."},
	{"gate.poll_timeout", "1s", "Timeout for one progress poll; a longer poll counts as a breaker failure."},

	{"wal.sample_interval", "10ms", "Shortest time between two WAL samples taken on demand: at most 100 small queries a second on the primary at the default, fewer when jobs arrive more slowly. A longer interval stamps jobs later, so more first passes differ on changing data."},
	{"wal.idle_sample_interval", "10s", "Time between WAL samples when no job is waiting."},

	{"shadow.workers", "8", "Shadow worker connections."},
	{"shadow.statement_timeout", "5s", "statement_timeout for each shadow job."},
	{"shadow.lock_timeout", "1s", "lock_timeout for each shadow job."},

	{"recheck.lock_timeout", "1s", "lock_timeout for each confirming read."},
	{"recheck.pool", "2", "Connections to the primary under the recheck role."},
	{"recheck.budget_fraction", "0.01", "Share of client primary time the rechecks may spend on the primary. The WAL sampler's and the catalog's queries aren't charged to it."},
	{"recheck.budget_window", "10s", "The budget holds at most this window's earnings."},
	{"recheck.max_rounds", "3", "Recheck rounds before a candidate ends unresolved."},
	{"recheck.confirm_delay", "100ms", "Wait before the second primary read that a confirmation needs. A commit can reach the shadow before the primary makes it visible; the second read sees it."},
	{"recheck.second_confirm_delay", "1s", "Wait before a third primary read, after the second also matched P0, for a primary starved for CPU that makes a commit visible late. 0 turns it off."},
	{"recheck.timeout_factor", "4", "A confirming read's timeout is this times the P0 duration."},
	{"recheck.min_timeout", "10ms", "Floor for a confirming read's timeout."},
	{"recheck.candidate_max_wait", "60s", "A waiting candidate older than this ends as unverified (budget)."},
	{"recheck.max_candidate_bytes", "64MiB", "Bound on rows kept by waiting candidates."},
	{"recheck.churn_limit", "5", "Rechecks of a shape that end unresolved because its data kept changing, in a row, before the shape stops being rechecked."},

	{"compare.example_bytes", "1MiB", "Rows kept per side for a mismatch example."},
	{"compare.canonical_max_value_bytes", "4KiB", "Values larger than this are hashed raw."},
	{"compare.allow_column_shape", "[]", "Column-shape differences to allow, as column, from and to."},

	{"breaker.window", "10s", "Sliding window for shadow attempts and failures."},
	{"breaker.min_attempts", "20", "Attempts needed in the window before the breaker can trip."},
	{"breaker.failure_ratio", "0.5", "Share of infrastructure failures that trips the breaker."},
	{"breaker.open_period", "30s", "Time in Tripped before a half-open check."},
	{"breaker.max_open_period", "5m", "Cap on the doubled open period."},
	{"breaker.trials", "5", "Trial jobs admitted in HalfOpen."},

	{"catalog.refresh", "60s", "Catalog refresh interval."},
	{"catalog.query_timeout", "5s", "Timeout for each catalog query."},
	{"preflight.subscription_poll", "10s", "How often subscription health is polled during a run."},

	{"classify.workers", "4", "Classifier worker goroutines."},
	{"classify.cache_entries", "10000", "Entries in each classification cache."},
	{"classify.worker_channel", "4096", "Records each classifier worker's channel holds."},
	{"classify.max_inflight_bytes", "64MiB", "Bound on bytes held in all classifier channels."},
	{"classify.max_held_bytes", "16MiB", "Bound on bytes of reads held until their transaction ends, apart from the channels' bound."},
	{"classify.denied_views", "[]", "Schema-qualified views whose statements are never shadowed."},
	{"classify.allowed_functions", "[]", "STABLE non-SQL functions known to read only published tables."},

	{"session.max_decoded_message", "1MiB", "Larger messages are copied through without being decoded."},
	{"session.max_record_bytes", "64KiB", "Larger statement records are replaced by stubs."},
	{"results.max_shapes", "10000", "Query shapes kept in the results store, and shapes whose recheck history the scheduler keeps."},

	{"settings.allowlist", "[search_path, TimeZone, DateStyle, IntervalStyle, extra_float_digits, bytea_output, standard_conforming_strings, client_encoding]", "Settings copied into shadow jobs."},
	{"settings.ignore", "[application_name, client_min_messages, statement_timeout, lock_timeout, idle_in_transaction_session_timeout]", "Settings that never taint a session."},

	{"drain.deadline", "20s", "Time sessions get to finish their transactions on shutdown."},

	{"run.warmup", "5m", "Statements in this first period are counted separately."},
	{"run.duration", "0s", "Run length; 0 runs until a stop signal."},
	{"run.max_statements", "0", "Stop after this many statements; 0 means no limit."},
	{"run.max_shadowed", "0", "Stop after this many shadowed reads; 0 means no limit."},

	{"verdict.min_samples_per_shape", "20", "Compared executions a shape needs to count as covered."},
	{"verdict.min_coverage", "0.8", "Coverage below this gives not enough evidence."},
	{"verdict.max_unverified_fraction", "0.1", "An unverified fraction above this gives not enough evidence."},

	{"report.top_n", "20", "Shapes listed in the report's summaries."},
	{"report.interim_interval", "5m", "How often the interim report is written."},
	{"report.examples_per_class", "3", "Examples kept per shape and class."},
	{"report.max_example_bytes", "32MiB", "Bound on rows kept by all examples."},
	{"report.show_values", "false", "Show values in examples instead of type names."},
	{"report.dir", "./reports", "Directory for reports."},
}
