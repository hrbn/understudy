//go:build integration

package integration

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/hrbn/understudy/internal/pgtest"
	"github.com/hrbn/understudy/internal/report"
)

// End-to-end recheck through the proxy binary (design item 77, milestone 3
// cases): a value changed on the shadow only is confirmed, a narrowed
// column is a column-shape failure found without a recheck, and a table
// that is written throughout the run confirms nothing. The final report
// carries all three, masks every value, and its counts reconcile.
//
// Settings:
//
//	UNDERSTUDY_IT_M3_SECONDS  load time before SIGTERM (default 20)

const (
	// plantedAccount's balance differs on the shadow. Nothing writes it on
	// the primary, so replication never repairs it.
	plantedAccount = 7
	// plantedBalance is the primary's balance for plantedAccount, distinctive
	// enough that finding it in a report means a value leaked.
	plantedBalance = "48213.771906"
	accountCount   = 200
	counterCount   = 50
	paymentCount   = 100
)

var (
	accountsShapeSQL = "SELECT id, balance FROM accounts WHERE id = $1"
	paymentsShapeSQL = "SELECT id, amount FROM payments WHERE id = $1"
	countersShapeSQL = "SELECT id, value FROM counters WHERE id = $1"
)

func TestProxyMilestone3(t *testing.T) {
	cluster := pgtest.Start(t, pgtest.Options{
		PrimarySchema: "test/integration/testdata/m3.sql",
		ShadowSchema:  "test/integration/testdata/m3_shadow.sql",
	})
	t.Logf("primary %s, shadow %s", cluster.PrimaryVersion, cluster.ShadowVersion)
	fillMilestone3Tables(t, cluster)

	reportDir := t.TempDir()
	proxy := pgtest.StartProxy(t, cluster, map[string]any{
		"run":     map[string]any{"warmup": "0s"},
		"verdict": map[string]any{"min_samples_per_shape": 5},
		"report":  map[string]any{"dir": reportDir, "interim_interval": "1s"},
	})

	loadTime := envDuration(t, "UNDERSTUDY_IT_M3_SECONDS", 20*time.Second)
	loadStarted := time.Now()
	ctx, stopLoad := context.WithCancel(t.Context())
	var group sync.WaitGroup
	var loadErrors errorList
	group.Go(func() { writeCounters(ctx, t, cluster, &loadErrors) })
	for range 4 {
		conn, err := pgx.Connect(t.Context(), proxy.DSN(""))
		if err != nil {
			t.Fatal(err)
		}
		group.Go(func() {
			defer func() { _ = conn.Close(context.Background()) }()
			readThroughProxy(ctx, conn, &loadErrors)
		})
	}

	hasInterim := waitForFile(filepath.Join(reportDir, "report-*.interim.json"), loadTime)
	time.Sleep(time.Until(loadStarted.Add(loadTime)))
	stopLoad()
	group.Wait()
	for _, err := range loadErrors.all() {
		t.Errorf("load: %v", err)
	}
	logRecheckMetrics(t, &metricsReader{url: proxy.AdminURL + "/metrics"})
	proxy.Signal(t, syscall.SIGTERM)
	if exitCode := proxy.WaitExit(t, 60*time.Second); exitCode != 0 {
		t.Fatalf("proxy exit code %d, want 0", exitCode)
	}
	if !hasInterim {
		t.Error("no interim report appeared during the run")
	}

	final := proxy.FinalReport(t)
	checkReportAccounting(t, final)
	checkMilestone3Verdict(t, final)
	checkNoValueLeaked(t, reportDir)
}

func fillMilestone3Tables(t *testing.T, cluster *pgtest.Cluster) {
	t.Helper()
	cluster.ExecPrimary(t, `
INSERT INTO accounts (id, owner, balance) SELECT i, i % 17, i * 3.25 FROM generate_series(1, 200) AS i;
UPDATE accounts SET balance = `+plantedBalance+` WHERE id = 7;
INSERT INTO payments (id, amount) SELECT i, i + 0.123456 FROM generate_series(1, 100) AS i;
INSERT INTO counters (id, value) SELECT i, 0 FROM generate_series(1, 50) AS i`)
	for deadline := time.Now().Add(time.Minute); ; {
		if cluster.QueryShadowValue(t, "SELECT count(*) FROM payments") == "100" &&
			cluster.QueryShadowValue(t, "SELECT balance FROM accounts WHERE id = 7") == plantedBalance {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the shadow didn't receive the rows within a minute")
		}
		time.Sleep(200 * time.Millisecond)
	}
	// The planted defect: the shadow's copy of one account differs, as if a
	// migration had changed it.
	cluster.ExecShadow(t, "UPDATE accounts SET balance = balance + 0.01 WHERE id = 7")
}

// writeCounters updates the counters on the primary, about 200 times a
// second, until ctx ends.
func writeCounters(ctx context.Context, t *testing.T, cluster *pgtest.Cluster, failures *errorList) {
	conn, err := pgx.Connect(ctx, cluster.PrimaryDSN(t, ""))
	if err != nil {
		failures.add(err)
		return
	}
	defer func() { _ = conn.Close(context.Background()) }()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		_, err := conn.Exec(ctx, "UPDATE counters SET value = value + 1 WHERE id = $1", 1+rand.IntN(counterCount))
		if err != nil && ctx.Err() == nil {
			failures.add(err)
			return
		}
	}
}

// readsPerSecond is each reader's rate. With 4 readers, 1,000 reads a
// second stay within what the shadow workers run on one host, so the gate
// doesn't back up: this test is about the recheck, and G2 covers overload.
const readsPerSecond = 250

// readThroughProxy runs the three shapes through the proxy until ctx ends.
// A tenth of the account reads ask for the planted account.
func readThroughProxy(ctx context.Context, conn *pgx.Conn, failures *errorList) {
	ticker := time.NewTicker(time.Second / readsPerSecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		var query string
		var id int
		switch choice := rand.IntN(3); {
		case choice == 0 && rand.IntN(10) == 0:
			query, id = accountsShapeSQL, plantedAccount
		case choice == 0:
			query, id = accountsShapeSQL, 1+rand.IntN(accountCount)
		case choice == 1:
			query, id = paymentsShapeSQL, 1+rand.IntN(paymentCount)
		default:
			query, id = countersShapeSQL, 1+rand.IntN(counterCount)
		}
		rows, err := conn.Query(ctx, query, id)
		if err == nil {
			for rows.Next() {
			}
			rows.Close()
			err = rows.Err()
		}
		if err != nil && ctx.Err() == nil && !errors.Is(err, context.Canceled) {
			failures.add(err)
			return
		}
	}
}

func checkMilestone3Verdict(t *testing.T, final report.Report) {
	t.Helper()
	if final.Verdict.Result != "fail" {
		t.Fatalf("verdict %s %v, want fail", final.Verdict.Result, final.Verdict.Reasons)
	}
	for _, reason := range []string{"confirmed_mismatch", "column_shape"} {
		if !strings.Contains(strings.Join(final.Verdict.Reasons, ","), reason) {
			t.Errorf("verdict reasons %v lack %s", final.Verdict.Reasons, reason)
		}
	}

	accounts := shapeBySQL(t, final, "accounts")
	if accounts.Classes["value"] == 0 || !accounts.IsFailing {
		t.Errorf("accounts shape classes %v, want a confirmed value mismatch", accounts.Classes)
	}
	if example := firstExample(accounts, "value"); example == nil {
		t.Error("the accounts shape kept no value example")
	} else if example.Diff == nil || len(example.Diff.OnlyPrimary) != 1 || len(example.Diff.OnlyShadow) != 1 {
		t.Errorf("value example diff %+v, want one row on each side", example.Diff)
	}

	payments := shapeBySQL(t, final, "payments")
	example := firstExample(payments, "column_shape")
	if example == nil {
		t.Fatalf("payments shape classes %v, want column_shape", payments.Classes)
	}
	var amount *report.ColumnChange
	for i := range example.Columns {
		if example.Columns[i].Name == "amount" {
			amount = &example.Columns[i]
		}
	}
	if amount == nil || !amount.IsChanged || amount.PrimaryType != "numeric(18,6)" || amount.ShadowType != "numeric(18,2)" {
		t.Errorf("amount column %+v, want numeric(18,6) changed to numeric(18,2)", amount)
	}

	counters := shapeBySQL(t, final, "counters")
	for _, class := range []string{"value", "row_count", "error"} {
		if counters.Classes[class] != 0 {
			t.Errorf("the counters shape, whose only differences are lag, confirmed %d %s mismatches", counters.Classes[class], class)
		}
	}
	t.Logf("accounts classes %v; payments classes %v; counters classes %v; candidates %+v",
		accounts.Classes, payments.Classes, counters.Classes, final.Candidates)
}

func shapeBySQL(t *testing.T, final report.Report, table string) report.Shape {
	t.Helper()
	for _, shape := range final.Shapes {
		if strings.Contains(shape.SQL, "FROM "+table+" ") {
			return shape
		}
	}
	t.Fatalf("the report has no shape reading %s", table)
	return report.Shape{}
}

func firstExample(shape report.Shape, class string) *report.Example {
	for i := range shape.Examples {
		if shape.Examples[i].Class == class {
			return &shape.Examples[i]
		}
	}
	return nil
}

// checkNoValueLeaked fails if a report holds the planted balance, or its
// shadow-side value, with report.show_values off.
func checkNoValueLeaked(t *testing.T, reportDir string) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(reportDir, "report-*"))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, value := range []string{plantedBalance, "48213.781906", "48213.77"} {
			if strings.Contains(string(data), value) {
				t.Errorf("%s holds the value %s", filepath.Base(path), value)
			}
		}
	}
}

// logRecheckMetrics logs the metrics that explain how candidates ended:
// the budget, the rechecks, the first-pass comparisons and the gate.
func logRecheckMetrics(t *testing.T, metrics *metricsReader) {
	t.Helper()
	text, err := metrics.scrape(t.Context())
	if err != nil {
		t.Fatalf("scrape: %v", err)
	}
	prefixes := []string{
		"understudy_budget_seconds_total", "understudy_rechecks_total", "understudy_comparisons_total",
		"understudy_gate_jobs", "understudy_shadow_lag", `understudy_statements_total{outcome="dropped"`,
	}
	for line := range strings.SplitSeq(text, "\n") {
		for _, prefix := range prefixes {
			if strings.HasPrefix(line, prefix) {
				t.Log(line)
			}
		}
	}
}

// envDuration reads a whole number of seconds from the environment.
func envDuration(t *testing.T, name string, fallback time.Duration) time.Duration {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	seconds, err := strconv.Atoi(value)
	if err != nil || seconds <= 0 {
		t.Fatalf("%s=%q: want a positive number of seconds", name, value)
	}
	return time.Duration(seconds) * time.Second
}

// waitForFile reports whether a file matching pattern appears within
// timeout.
func waitForFile(pattern string, timeout time.Duration) bool {
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if matches, _ := filepath.Glob(pattern); len(matches) > 0 {
			return true
		}
	}
	return false
}

// errorList collects errors from load goroutines.
type errorList struct {
	mutex  sync.Mutex
	errors []error
}

func (l *errorList) add(err error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.errors = append(l.errors, err)
}

func (l *errorList) all() []error {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return append([]error(nil), l.errors...)
}
