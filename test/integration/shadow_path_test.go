//go:build integration

package integration

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hrbn/understudy/internal/pgtest"
)

// Milestone 2 cases of design item 77: G2 (the shadow path never hurts the
// client), the breaker's trip and recovery, the accounting identity (G6),
// and G5's role enforcement.
//
// Settings:
//
//	UNDERSTUDY_IT_G2_DURATION  length of each pgbench run (default 3m)
//
// G2 is judged on the proxy's share of each fault run's latency, compared
// with the healthy run: the forward delay and the scheduler latency (see
// checkG2). Every run's client p99, latency distribution and p99 per 30 s
// window are logged and not checked. On one host the databases compete for
// the same CPU, so the client p99 moves by as much as 39% between runs
// under the same conditions while the proxy's time stays flat.

const (
	g2Clients = 10
	g2Rate    = 500 // transactions per second, across all clients

	// Values of understudy_breaker_state.
	breakerNormal  = 0
	breakerTripped = 1

	openPeriod = 30 * time.Second
)

func TestProxyMilestone2(t *testing.T) {
	cluster := pgtest.Start(t, pgtest.Options{
		PrimarySchema:      "test/integration/testdata/shadow_path.sql",
		HasShadowToxiproxy: true,
	})
	t.Logf("primary %s, shadow %s", cluster.PrimaryVersion, cluster.ShadowVersion)
	fillPgbenchTables(t, cluster)

	t.Run("role_enforcement", func(t *testing.T) { testRoleEnforcement(t, cluster) })
	t.Run("faults", func(t *testing.T) { testFaults(t, cluster) })
}

// fillPgbenchTables loads scale 10 on the primary and waits until the
// shadow has every account.
func fillPgbenchTables(t *testing.T, cluster *pgtest.Cluster) {
	t.Helper()
	cluster.ExecPrimary(t, `
INSERT INTO pgbench_branches (bid, bbalance) SELECT i, 0 FROM generate_series(1, 10) AS i;
INSERT INTO pgbench_tellers (tid, bid, tbalance) SELECT i, (i - 1) / 10 + 1, 0 FROM generate_series(1, 100) AS i;
INSERT INTO pgbench_accounts (aid, bid, abalance, filler) SELECT i, (i - 1) / 100000 + 1, 0, '' FROM generate_series(1, 1000000) AS i`)
	for deadline := time.Now().Add(3 * time.Minute); ; {
		if cluster.QueryShadowValue(t, "SELECT count(*) FROM pgbench_accounts") == "1000000" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the shadow didn't receive the pgbench rows within 3 minutes")
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// testRoleEnforcement is G5's enforcement check: connected directly as each
// proxy role, so the classifier never sees the statements, every write
// path fails and leaves nothing behind. Each statement runs three ways:
// with the role's read-only default, inside the job transaction, and in a
// transaction that asks for READ WRITE, where only privileges stop it.
func testRoleEnforcement(t *testing.T, cluster *pgtest.Cluster) {
	writes := map[string]string{
		"data-modifying CTE":  "WITH moved AS (DELETE FROM pgbench_history RETURNING 1) SELECT count(*) FROM moved",
		"volatile function":   "SELECT record_visit()",
		"nextval":             "SELECT nextval('visit_ids')",
		"insert through view": "INSERT INTO recent_history (tid, bid, aid, delta, mtime) VALUES (1, 1, 1, 0, now())",
	}
	transactions := map[string]string{
		"read-only default": "",
		"job transaction":   "BEGIN READ ONLY ISOLATION LEVEL READ COMMITTED",
		"read write":        "BEGIN READ WRITE",
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for role, dsn := range map[string]string{
		pgtest.RoleShadow:  cluster.ShadowDSN(t, pgtest.RoleShadow),
		pgtest.RoleRecheck: cluster.PrimaryDSN(t, pgtest.RoleRecheck),
	} {
		connection := pgtest.Connect(t, dsn)
		for writeName, write := range writes {
			for transactionName, begin := range transactions {
				if begin != "" {
					if _, err := connection.Exec(ctx, begin).ReadAll(); err != nil {
						t.Fatalf("%s: %s: %v", role, begin, err)
					}
				}
				_, err := connection.Exec(ctx, write).ReadAll()
				var serverError *pgconn.PgError
				if !errors.As(err, &serverError) {
					t.Errorf("%s, %s, %s: got %v, want a server error", role, writeName, transactionName, err)
				} else {
					t.Logf("%s, %s, %s: %s %s", role, writeName, transactionName, serverError.Code, serverError.Message)
				}
				if begin != "" {
					if _, err := connection.Exec(ctx, "ROLLBACK").ReadAll(); err != nil {
						t.Fatalf("%s: ROLLBACK: %v", role, err)
					}
				}
			}
		}
	}
	for side, value := range map[string]string{
		"primary history rows": cluster.QueryPrimaryValue(t, "SELECT count(*) FROM pgbench_history"),
		"shadow history rows":  cluster.QueryShadowValue(t, "SELECT count(*) FROM pgbench_history"),
		"primary sequence":     cluster.QueryPrimaryValue(t, "SELECT is_called FROM visit_ids"),
		"shadow sequence":      cluster.QueryShadowValue(t, "SELECT is_called FROM visit_ids"),
	} {
		if value != "0" && value != "f" {
			t.Errorf("%s: %s, want nothing written", side, value)
		}
	}
}

// g2Script runs pgbench's select-only script at a fixed rate and prints
// pgbench's summary, then the p99 of service latency in microseconds: each
// logged transaction's time minus its schedule lag.
const g2Script = `#!/usr/bin/env bash
set -uo pipefail
cd /tmp
pgbench --no-vacuum --select-only --client "$2" --jobs 2 --rate "$3" --time "$4" \
	--log --log-prefix=/tmp/latency "$1" > /tmp/summary 2>&1
status=$?
cat /tmp/summary
cat /tmp/latency.* | awk '{print $3 - $7}' | sort -n |
	awk '{value[NR] = $1} END {
		printf "p99_us %d\nsamples %d\n", value[int(NR * 0.99)], NR
		printf "distribution_us p50 %d p90 %d p99 %d p99.9 %d max %d\n",
			value[int(NR * 0.5)], value[int(NR * 0.9)], value[int(NR * 0.99)], value[int(NR * 0.999)], value[NR]
	}'
# p99 for each 30 s window, to tell an effect tied to a moment in the run
# (a breaker trip, a resume) from noise spread across it.
cat /tmp/latency.* | awk '{print int($5 / 30), $3 - $7}' | sort -k1,1n -k2,2n |
	awk 'function report(   rank) { rank = int(count * 0.99); if (rank < 1) rank = 1; printf " %d", value[rank]; count = 0 }
		BEGIN { printf "window_p99_us" }
		$1 != window && count > 0 { report() }
		{ window = $1; value[++count] = $2 }
		END { if (count > 0) report(); printf "\n" }'
exit $status
`

type pgbenchRun struct {
	p99     time.Duration
	samples int
	failed  int
}

var (
	p99Line     = regexp.MustCompile(`(?m)^p99_us (\d+)$`)
	samplesLine = regexp.MustCompile(`(?m)^samples (\d+)$`)
	failedLine  = regexp.MustCompile(`(?m)^number of failed transactions: (\d+)`)

	distributionLine = regexp.MustCompile(`(?m)^distribution_us .*$`)
	windowLine       = regexp.MustCompile(`(?m)^window_p99_us .*$`)
)

// runPgbench runs g2Script through the proxy and fails the test if pgbench
// fails or reports a failed transaction.
func runPgbench(t *testing.T, cluster *pgtest.Cluster, proxy *pgtest.Proxy, duration time.Duration, label string) pgbenchRun {
	t.Helper()
	files := []pgtest.ContainerFile{
		{Path: "/ca.crt", Data: cluster.CAData(t)},
		{Path: "/g2.sh", Data: []byte(g2Script)},
	}
	output, exitCode := cluster.RunOnHostNetwork(t, duration+2*time.Minute, files,
		"bash", "/g2.sh", cluster.ContainerDSN(proxy.DSN(""), "/ca.crt"),
		strconv.Itoa(g2Clients), strconv.Itoa(g2Rate), strconv.Itoa(int(duration.Seconds())))
	if exitCode != 0 {
		t.Fatalf("%s: pgbench exited %d:\n%s", label, exitCode, output)
	}
	var run pgbenchRun
	for pattern, target := range map[*regexp.Regexp]*int{samplesLine: &run.samples, failedLine: &run.failed} {
		if match := pattern.FindStringSubmatch(output); match != nil {
			*target, _ = strconv.Atoi(match[1])
		}
	}
	match := p99Line.FindStringSubmatch(output)
	if match == nil || run.samples == 0 {
		t.Fatalf("%s: no latency in pgbench output:\n%s", label, output)
	}
	microseconds, _ := strconv.Atoi(match[1])
	run.p99 = time.Duration(microseconds) * time.Microsecond
	t.Logf("%s: p99 %v over %d transactions, %d failed", label, run.p99, run.samples, run.failed)
	for _, pattern := range []*regexp.Regexp{distributionLine, windowLine} {
		if match := pattern.FindString(output); match != "" {
			t.Logf("%s: %s", label, match)
		}
	}
	if run.failed != 0 {
		t.Errorf("%s: %d failed transactions, want 0:\n%s", label, run.failed, output)
	}
	return run
}

func testFaults(t *testing.T, cluster *pgtest.Cluster) {
	duration := 3 * time.Minute
	if value := os.Getenv("UNDERSTUDY_IT_G2_DURATION"); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil {
			t.Fatal(err)
		}
		duration = parsed
	}
	proxy := pgtest.StartProxy(t, cluster, map[string]any{
		"breaker": map[string]any{"open_period": openPeriod.String()},
	})
	metrics := &metricsReader{url: proxy.AdminURL + "/metrics"}

	// Unmeasured, so the healthy run doesn't pay for a cold buffer cache
	// that the later runs would find warm.
	runPgbench(t, cluster, proxy, min(duration, 30*time.Second), "warm-up")
	healthy := measuredRun(t, cluster, proxy, metrics, duration, "healthy")
	if shadowed := metrics.sum(t, `understudy_statements_total{outcome="shadowed"`); shadowed == 0 {
		t.Fatal("the healthy run shadowed nothing")
	}
	checkFault := func(t *testing.T, label string, run measuredResult) {
		t.Helper()
		metrics.logBreakerAndDrops(t, label)
		checkG2(t, label, healthy, run)
	}

	t.Run("kill", func(t *testing.T) {
		cluster.KillShadow(t)
		killedAt := time.Now()
		trippedAfter := metrics.watchState(breakerTripped, killedAt)
		run := measuredRun(t, cluster, proxy, metrics, duration, "shadow killed")
		checkFault(t, "shadow killed", run)
		if after := trippedAfter(); after < 0 || after > 15*time.Second {
			t.Errorf("breaker reached Tripped %v after the kill, want within 15 s", after)
		}
		cluster.StartShadow(t)
		expectRecovery(t, metrics, proxy)
	})

	t.Run("pause", func(t *testing.T) {
		cluster.PauseShadow(t)
		run := measuredRun(t, cluster, proxy, metrics, duration, "shadow paused")
		cluster.UnpauseShadow(t)
		checkFault(t, "shadow paused", run)
		expectRecovery(t, metrics, proxy)
	})

	t.Run("slow", func(t *testing.T) {
		cluster.SlowShadow(t, 200*time.Millisecond)
		run := measuredRun(t, cluster, proxy, metrics, duration, "shadow slow")
		cluster.RestoreShadowSpeed(t)
		checkFault(t, "shadow slow", run)
	})

	t.Run("accounting_identity", func(t *testing.T) {
		expectAccountingIdentity(t, metrics)
	})
}

// expectRecovery runs a light load through the proxy, so half-open has
// trial jobs, until the breaker is Normal. It fails if that takes longer
// than twice the open period plus 10 s, or if a client query fails.
func expectRecovery(t *testing.T, metrics *metricsReader, proxy *pgtest.Proxy) {
	t.Helper()
	started := time.Now()
	limit := 2*openPeriod + 10*time.Second
	ctx, cancel := context.WithTimeout(t.Context(), limit+30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, proxy.DSN(""))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	for {
		if _, err := conn.Exec(ctx, "SELECT abalance FROM pgbench_accounts WHERE aid = $1", rand.IntN(1_000_000)+1); err != nil {
			t.Fatalf("client query during recovery: %v", err)
		}
		if metrics.value(t, "understudy_breaker_state") == breakerNormal {
			t.Logf("breaker Normal %v after the shadow returned", time.Since(started).Round(time.Second))
			return
		}
		if time.Since(started) > limit {
			t.Fatalf("breaker not Normal %v after the shadow returned, want within %v", time.Since(started).Round(time.Second), limit)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// expectAccountingIdentity waits for outcomes to catch up with the
// statements seen: once traffic stops, every statement ends shadowed,
// skipped or dropped, so statements_total sums to statements_seen_total.
func expectAccountingIdentity(t *testing.T, metrics *metricsReader) {
	t.Helper()
	var seen, outcomes float64
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		seen = metrics.value(t, "understudy_statements_seen_total")
		outcomes = metrics.sum(t, "understudy_statements_total{")
		if seen == outcomes && metrics.value(t, "understudy_gate_jobs") == 0 {
			t.Logf("seen %.0f = shadowed %.0f + skipped %.0f + dropped %.0f", seen,
				metrics.sum(t, `understudy_statements_total{outcome="shadowed"`),
				metrics.sum(t, `understudy_statements_total{outcome="skipped"`),
				metrics.sum(t, `understudy_statements_total{outcome="dropped"`))
			return
		}
	}
	t.Fatalf("statements_seen_total %.0f, statements_total sums to %.0f", seen, outcomes)
}

// logBreakerAndDrops logs the breaker transitions and drop reasons so far.
func (m *metricsReader) logBreakerAndDrops(t *testing.T, label string) {
	t.Helper()
	text, err := m.scrape(t.Context())
	if err != nil {
		t.Fatalf("scrape: %v", err)
	}
	var lines []string
	for line := range strings.SplitSeq(text, "\n") {
		if strings.HasPrefix(line, "understudy_breaker_transitions_total{") ||
			strings.HasPrefix(line, `understudy_statements_total{outcome="dropped"`) {
			lines = append(lines, line)
		}
	}
	t.Logf("%s, totals so far:\n%s", label, strings.Join(lines, "\n"))
}

// metricsReader reads the proxy's /metrics.
// measuredRun is runPgbench plus the proxy's share of the run's latency:
// the forward delay (time messages spent inside the proxy) and the
// scheduler latency (time the proxy's goroutines waited, runnable, for a
// thread). Neither counts time the databases took.
func measuredRun(t *testing.T, cluster *pgtest.Cluster, proxy *pgtest.Proxy, metrics *metricsReader, duration time.Duration, label string) measuredResult {
	t.Helper()
	before := metrics.proxyTimes(t)
	client := runPgbench(t, cluster, proxy, duration, label)
	after := metrics.proxyTimes(t)
	result := measuredResult{client: client, proxyTimeBySeries: map[string]delayHistogram{}}
	for _, series := range proxyTimeSeries {
		result.proxyTimeBySeries[series] = after[series].minus(before[series])
		t.Logf("%s: %s: %s", label, series, result.proxyTimeBySeries[series])
	}
	return result
}

type measuredResult struct {
	client            pgbenchRun
	proxyTimeBySeries map[string]delayHistogram
}

// proxyTimeSeries names the histograms G2 is judged on, in log order.
var proxyTimeSeries = []string{"forward delay to_primary", "forward delay to_client", "scheduler latency"}

// slowProxyTime is the line G2 draws. A fault run fails a series only when
// both its tail and its share over the line are clearly worse than the
// healthy run's. A host short of CPU (CI's shared runners, this project's
// laptop) moves the p99.9 by a bucket or puts a few more messages over
// 1 ms between runs under the same conditions, so either measure alone
// failed runs in which the proxy did less work than when healthy.
const (
	slowProxyTime = time.Millisecond
	// slowProxyTimeFraction is the smallest share over slowProxyTime that
	// fails a fault run.
	slowProxyTimeFraction = 5.0 / 10_000
	// slowShareFactor is how many times the healthy run's share over
	// slowProxyTime a fault run must exceed, when that is larger.
	slowShareFactor = 2
	// tailBucketFactor is how many times the healthy run's p99.9 bucket
	// bound a fault run's must exceed: the buckets double, so more than one
	// bucket higher.
	tailBucketFactor = 2
)

// checkG2 fails the test when a series of a fault run's proxy time has both
// a p99.9 more than one bucket above the healthy run's, and a share over
// slowProxyTime above the larger of slowProxyTimeFraction and
// slowShareFactor times the healthy run's share. Either one alone is
// logged. The client p99 is logged and not checked, because on one host it
// moves by as much as 39% between runs under the same conditions while the
// proxy's time stays flat.
func checkG2(t *testing.T, label string, healthy, run measuredResult) {
	t.Helper()
	t.Logf("%s: client p99 %v, healthy run %v (logged, not checked)", label, run.client.p99, healthy.client.p99)
	for _, series := range proxyTimeSeries {
		faulted, baseline := run.proxyTimeBySeries[series], healthy.proxyTimeBySeries[series]
		if faulted.total() == 0 || baseline.total() == 0 {
			t.Errorf("%s: %s: no observations (healthy run %.0f, this run %.0f)", label, series, baseline.total(), faulted.total())
			continue
		}
		comparison := compareProxyTime(baseline, faulted)
		finding := fmt.Sprintf("%s: %s: p99.9 under %s (healthy run %s); %.0f of %.0f over %v, limit %.2f%%",
			label, series, formatBound(comparison.tail), formatBound(comparison.baselineTail),
			comparison.slow, faulted.total(), slowProxyTime, comparison.limit*100)
		switch {
		case comparison.isTailWorse && comparison.isShareWorse:
			t.Errorf("%s: both the tail and the share over the line are worse than the healthy run's", finding)
		case comparison.isTailWorse || comparison.isShareWorse:
			t.Logf("%s: only one measure is worse (logged, not failed)", finding)
		}
	}
}

// proxyTimeComparison is one series of a fault run measured against the
// healthy run, as checkG2 judges it.
type proxyTimeComparison struct {
	tail, baselineTail float64 // p99.9 bucket bounds, in seconds
	slow               float64 // the fault run's observations over slowProxyTime
	limit              float64 // the share over slowProxyTime that fails
	isTailWorse        bool
	isShareWorse       bool
}

func compareProxyTime(baseline, faulted delayHistogram) proxyTimeComparison {
	comparison := proxyTimeComparison{
		tail:         faulted.boundAt(0.999),
		baselineTail: baseline.boundAt(0.999),
		slow:         faulted.countOver(slowProxyTime.Seconds()),
		limit:        max(slowProxyTimeFraction, slowShareFactor*baseline.countOver(slowProxyTime.Seconds())/baseline.total()),
	}
	comparison.isTailWorse = comparison.tail > tailBucketFactor*comparison.baselineTail
	comparison.isShareWorse = comparison.slow > faulted.total()*comparison.limit
	return comparison
}

// delayHistogram is one series of a Prometheus histogram: cumulative counts
// by upper bound, in the order the exposition lists them, without +Inf.
// count is the series' _count, which includes observations over the last
// bound.
type delayHistogram struct {
	upperBounds []float64
	cumulative  []float64
	count       float64
}

var (
	proxyTimeBucketLine = regexp.MustCompile(`^understudy_(forward_delay|scheduler_latency)_seconds_bucket\{(?:direction="([a-z_]+)",)?le="([^"]+)"\} (\S+)$`)
	proxyTimeCountLine  = regexp.MustCompile(`^understudy_(forward_delay|scheduler_latency)_seconds_count(?:\{direction="([a-z_]+)"\})? (\S+)$`)
)

// proxyTimes reads the histograms in proxyTimeSeries, keyed by series name.
func (m *metricsReader) proxyTimes(t *testing.T) map[string]delayHistogram {
	t.Helper()
	text, err := m.scrape(t.Context())
	if err != nil {
		t.Fatalf("scrape: %v", err)
	}
	seriesName := func(metric, direction string) string {
		if direction == "" {
			return strings.ReplaceAll(metric, "_", " ")
		}
		return strings.ReplaceAll(metric, "_", " ") + " " + direction
	}
	histogramBySeries := map[string]delayHistogram{}
	for line := range strings.SplitSeq(text, "\n") {
		if match := proxyTimeCountLine.FindStringSubmatch(line); match != nil {
			histogram := histogramBySeries[seriesName(match[1], match[2])]
			histogram.count, _ = strconv.ParseFloat(match[3], 64)
			histogramBySeries[seriesName(match[1], match[2])] = histogram
			continue
		}
		match := proxyTimeBucketLine.FindStringSubmatch(line)
		if match == nil {
			continue
		}
		upperBound, err := strconv.ParseFloat(match[3], 64)
		if err != nil || math.IsInf(upperBound, 1) {
			continue
		}
		cumulative, _ := strconv.ParseFloat(match[4], 64)
		histogram := histogramBySeries[seriesName(match[1], match[2])]
		histogram.upperBounds = append(histogram.upperBounds, upperBound)
		histogram.cumulative = append(histogram.cumulative, cumulative)
		histogramBySeries[seriesName(match[1], match[2])] = histogram
	}
	return histogramBySeries
}

// minus returns the observations made between earlier and h.
func (h delayHistogram) minus(earlier delayHistogram) delayHistogram {
	difference := delayHistogram{upperBounds: h.upperBounds, count: h.count - earlier.count}
	for i, cumulative := range h.cumulative {
		if i < len(earlier.cumulative) {
			cumulative -= earlier.cumulative[i]
		}
		difference.cumulative = append(difference.cumulative, cumulative)
	}
	return difference
}

func (h delayHistogram) total() float64 { return h.count }

// boundAt returns the smallest upper bound with at least quantile of the
// observations at or under it, or +Inf if that's past the last bound.
func (h delayHistogram) boundAt(quantile float64) float64 {
	for i, cumulative := range h.cumulative {
		if cumulative >= quantile*h.count {
			return h.upperBounds[i]
		}
	}
	return math.Inf(1)
}

// countOver returns how many observations exceeded the largest bucket
// bound at or under limit.
func (h delayHistogram) countOver(limit float64) float64 {
	under := 0.0
	for i, upperBound := range h.upperBounds {
		if upperBound <= limit {
			under = h.cumulative[i]
		}
	}
	return h.count - under
}

func (h delayHistogram) String() string {
	if h.count <= 0 {
		return "no observations"
	}
	return fmt.Sprintf("%.0f observed, p50 <= %s, p99 <= %s, p99.9 <= %s, %.0f over %v",
		h.count, formatBound(h.boundAt(0.5)), formatBound(h.boundAt(0.99)), formatBound(h.boundAt(0.999)),
		h.countOver(slowProxyTime.Seconds()), slowProxyTime)
}

func formatBound(seconds float64) string {
	if math.IsInf(seconds, 1) {
		return "+Inf"
	}
	return time.Duration(seconds * float64(time.Second)).Round(100 * time.Nanosecond).String()
}

type metricsReader struct {
	url string
}

func (m *metricsReader) scrape(ctx context.Context) (string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, m.url, nil)
	if err != nil {
		return "", err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	return string(body), err
}

// sum adds the values of every series whose line starts with prefix: a
// metric name followed by a space for one series, or a name and part of
// its labels for several.
func (m *metricsReader) sum(t *testing.T, prefix string) float64 {
	t.Helper()
	text, err := m.scrape(t.Context())
	if err != nil {
		t.Fatalf("scrape: %v", err)
	}
	return sumSeries(text, prefix)
}

func sumSeries(text, prefix string) float64 {
	var total float64
	scanner := bufio.NewScanner(strings.NewReader(text))
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		fields := strings.Fields(line)
		if value, err := strconv.ParseFloat(fields[len(fields)-1], 64); err == nil {
			total += value
		}
	}
	return total
}

// value reads a metric with no labels.
func (m *metricsReader) value(t *testing.T, name string) float64 {
	t.Helper()
	return m.sum(t, name+" ")
}

// watchState polls understudy_breaker_state in the background and returns
// a function that reports how long after since the state was first seen,
// or -1 if it never was. The returned function stops the polling.
func (m *metricsReader) watchState(state float64, since time.Time) func() time.Duration {
	var reachedAfter atomic.Int64
	reachedAfter.Store(-1)
	stop := make(chan struct{})
	var group sync.WaitGroup
	group.Go(func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
			}
			text, err := m.scrape(context.Background())
			if err == nil && sumSeries(text, "understudy_breaker_state ") == state {
				reachedAfter.Store(int64(time.Since(since)))
				return
			}
		}
	})
	return func() time.Duration {
		close(stop)
		group.Wait()
		return time.Duration(reachedAfter.Load())
	}
}

// testHistogram builds a delayHistogram with the proxy's doubling buckets
// from 7.8125 µs, placing count observations at bucket index and the rest
// of total in the first bucket.
func testHistogram(total float64, countByBucket map[int]float64) delayHistogram {
	histogram := delayHistogram{count: total}
	placed := 0.0
	for _, count := range countByBucket {
		placed += count
	}
	cumulative := 0.0
	for i := range 15 {
		histogram.upperBounds = append(histogram.upperBounds, 7.8125e-6*math.Pow(2, float64(i)))
		if i == 0 {
			cumulative += total - placed
		}
		cumulative += countByBucket[i]
		histogram.cumulative = append(histogram.cumulative, cumulative)
	}
	return histogram
}

// Bucket indexes in testHistogram.
const (
	bucket62us  = 3
	bucket125us = 4
	bucket250us = 5
	bucket500us = 6
	bucket2ms   = 8
)

func TestCompareProxyTime(t *testing.T) {
	cases := []struct {
		name                      string
		baseline, faulted         delayHistogram
		isTailWorse, isShareWorse bool
	}{
		{
			// CI, 15 to 15, shadow slow, forward delay to_primary.
			name:     "one bucket up and 10 messages over 1 ms",
			baseline: testHistogram(89936, map[int]float64{bucket62us: 91}),
			faulted:  testHistogram(89840, map[int]float64{bucket125us: 91, bucket2ms: 10}),
		},
		{
			// Local, 15 to 15, shadow slow, scheduler latency.
			name:     "one bucket up and 2 waits over 1 ms",
			baseline: testHistogram(105244, map[int]float64{bucket125us: 106}),
			faulted:  testHistogram(37170, map[int]float64{bucket250us: 38, bucket2ms: 2}),
		},
		{
			name:        "two buckets up, none over 1 ms",
			baseline:    testHistogram(90000, map[int]float64{bucket125us: 91}),
			faulted:     testHistogram(90000, map[int]float64{bucket500us: 91}),
			isTailWorse: true,
		},
		{
			name:         "1% over 1 ms",
			baseline:     testHistogram(90000, map[int]float64{bucket62us: 91}),
			faulted:      testHistogram(90000, map[int]float64{bucket2ms: 900}),
			isTailWorse:  true,
			isShareWorse: true,
		},
		{
			// The tail moves to 2 ms, but the share over 1 ms is only twice
			// the healthy run's, so only one measure is worse.
			name:        "twice the healthy run's share over 1 ms",
			baseline:    testHistogram(100000, map[int]float64{bucket2ms: 100}),
			faulted:     testHistogram(100000, map[int]float64{bucket2ms: 200}),
			isTailWorse: true,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := compareProxyTime(testCase.baseline, testCase.faulted)
			if got.isTailWorse != testCase.isTailWorse || got.isShareWorse != testCase.isShareWorse {
				t.Fatalf("tail %s against %s, %.0f over 1 ms with limit %.3f%%: tail worse %v, share worse %v; want %v, %v",
					formatBound(got.tail), formatBound(got.baselineTail), got.slow, got.limit*100,
					got.isTailWorse, got.isShareWorse, testCase.isTailWorse, testCase.isShareWorse)
			}
		})
	}
}
