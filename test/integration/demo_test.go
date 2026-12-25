//go:build integration

package integration

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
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

// Milestone 3 cases on the demo ledger (design item 77): planted defects 1,
// 2 and 4 (G4), the A/A run (G3) and prefix shadowing. They use the demo's
// schema, seed and load generator with a smaller data set.
//
// Settings:
//
//	UNDERSTUDY_IT_DEFECT_SECONDS  load time for the planted-defect runs (default 60)
//	UNDERSTUDY_IT_AA_SHADOWED     shadowed reads the A/A run stops after (default 50000)

const (
	demoPrimarySchema = "deploy/compose/primary/schema.sql"
	demoShadowSchema  = "deploy/compose/shadow/schema.sql"
	demoSeed          = "deploy/compose/setup/seed.sql"
	// loadgenRate is cmd/loadgen's default: 200 queries a second, 70 of
	// them writes.
	loadgenRate    = 200
	loadgenClients = 8
)

var demoSeedSizes = map[string]string{"customers": "2000", "accounts": "4000", "entries": "50000"}

// versionsDiffer reports whether the CI pair has different majors. Planted
// defects run only then, and the A/A run only when they're equal, so each
// matrix entry runs one kind (design item 77).
func versionsDiffer() bool {
	primary, shadow := os.Getenv("PG_PRIMARY_VERSION"), os.Getenv("PG_SHADOW_VERSION")
	if primary == "" {
		primary = "18"
	}
	if shadow == "" {
		shadow = "19"
	}
	return primary != shadow
}

func startDemoCluster(t *testing.T, shadowSchema string) *pgtest.Cluster {
	t.Helper()
	cluster := pgtest.Start(t, pgtest.Options{
		PrimarySchema: demoPrimarySchema,
		ShadowSchema:  shadowSchema,
		PrimarySeed:   demoSeed,
		SeedVariables: demoSeedSizes,
	})
	t.Logf("primary %s, shadow %s", cluster.PrimaryVersion, cluster.ShadowVersion)
	return cluster
}

// stopProxy sends SIGTERM, waits for a clean exit and returns the final
// report.
func stopProxy(t *testing.T, proxy *pgtest.Proxy) report.Report {
	t.Helper()
	proxy.Signal(t, syscall.SIGTERM)
	if exitCode := proxy.WaitExit(t, 90*time.Second); exitCode != 0 {
		t.Fatalf("proxy exit code %d, want 0", exitCode)
	}
	final := proxy.FinalReport(t)
	checkReportAccounting(t, final)
	return final
}

// Planted defects 1 and 2 (G4). Defect 1 narrows entries.amount to
// numeric(18,2) on the shadow: the direct amount read is a column shape
// failure, and the monthly totals, whose sum has no type modifier, are a
// confirmed value mismatch. Defect 2 gives customers.name another
// collation: the name range is a confirmed row count or value mismatch.
func TestPlantedDefects(t *testing.T) {
	if !versionsDiffer() {
		t.Skip("planted defects run on pairs with different majors")
	}
	cluster := startDemoCluster(t, demoShadowSchema)
	proxy := pgtest.StartProxy(t, cluster, map[string]any{
		"run":     map[string]any{"warmup": "0s"},
		"verdict": map[string]any{"min_samples_per_shape": 5},
	})
	loadTime := envDuration(t, "UNDERSTUDY_IT_DEFECT_SECONDS", 60*time.Second)
	summary := pgtest.RunLoadgen(t, proxy.DSN(""), loadgenRate, loadgenClients, loadTime)
	logRecheckMetrics(t, &metricsReader{url: proxy.AdminURL + "/metrics"})
	if summary.TotalErrors() != 0 {
		t.Errorf("loadgen errors %v", summary.Errors)
	}
	final := stopProxy(t, proxy)
	logShapes(t, final)

	if final.Verdict.Result != "fail" {
		t.Fatalf("verdict %s %v, want fail", final.Verdict.Result, final.Verdict.Reasons)
	}
	reasons := strings.Join(final.Verdict.Reasons, ",")
	for _, reason := range []string{"confirmed_mismatch", "column_shape"} {
		if !strings.Contains(reasons, reason) {
			t.Errorf("verdict reasons %v lack %s", final.Verdict.Reasons, reason)
		}
	}

	amountRead := shapeContaining(t, final, "SELECT id, amount FROM entries WHERE id")
	if example := firstExample(amountRead, "column_shape"); example == nil {
		t.Errorf("direct amount read classes %v, want column_shape", amountRead.Classes)
	} else if column := changedColumn(example, "amount"); column == nil ||
		column.PrimaryType != "numeric(18,6)" || column.ShadowType != "numeric(18,2)" {
		t.Errorf("amount column %+v, want numeric(18,6) changed to numeric(18,2)", column)
	}

	monthly := shapeContaining(t, final, "sum(amount)")
	if monthly.Classes["value"] == 0 || !monthly.IsFailing {
		t.Errorf("monthly totals classes %v, want a confirmed value mismatch", monthly.Classes)
	}
	if monthly.Classes["column_shape"] != 0 {
		t.Errorf("monthly totals classes %v: sum(amount) has no type modifier, so no column shape", monthly.Classes)
	}

	names := shapeContaining(t, final, "FROM customers WHERE name BETWEEN")
	if names.Classes["row_count"]+names.Classes["value"] == 0 || !names.IsFailing {
		t.Errorf("name range classes %v, want a confirmed row count or value mismatch", names.Classes)
	}

	points := shapeContaining(t, final, "SELECT id, customer_id, currency FROM accounts WHERE id")
	for _, class := range []string{"value", "row_count", "error"} {
		if points.Classes[class] != 0 {
			t.Errorf("point reads, whose only differences are lag, confirmed %d %s mismatches", points.Classes[class], class)
		}
	}
}

// Planted defect 4 (G4): replication paused for longer than gate.max_age.
// Waiting jobs are dropped as lag_exceeded_gate_window, nothing is
// confirmed, and the verdict is pass or not enough evidence.
func TestPausedReplication(t *testing.T) {
	if !versionsDiffer() {
		t.Skip("planted defects run on pairs with different majors")
	}
	cluster := startDemoCluster(t, demoPrimarySchema)
	proxy := pgtest.StartProxy(t, cluster, map[string]any{
		"run":     map[string]any{"warmup": "0s"},
		"verdict": map[string]any{"min_samples_per_shape": 5},
		"gate":    map[string]any{"max_age": "5s"},
	})
	loadgen := pgtest.StartLoadgen(t, proxy.DSN(""), loadgenRate, loadgenClients, 0)
	time.Sleep(20 * time.Second)
	cluster.PauseReplication(t)
	time.Sleep(15 * time.Second)
	cluster.ResumeReplication(t)
	time.Sleep(25 * time.Second)
	summary := loadgen.Stop(t)
	logRecheckMetrics(t, &metricsReader{url: proxy.AdminURL + "/metrics"})
	if summary.TotalErrors() != 0 {
		t.Errorf("loadgen errors %v", summary.Errors)
	}
	final := stopProxy(t, proxy)
	logShapes(t, final)

	if final.Counts.Dropped["lag_exceeded_gate_window"] == 0 {
		t.Errorf("drops %v, want lag_exceeded_gate_window", final.Counts.Dropped)
	}
	checkNothingConfirmed(t, final)
	if result := final.Verdict.Result; result != "pass" && result != "not_enough_evidence" {
		t.Errorf("verdict %s %v, want pass or not_enough_evidence", result, final.Verdict.Reasons)
	}
}

// The A/A run (G3): an identical shadow under the load generator's writes
// confirms nothing, and at most 10% of candidates end unverified, or the
// run wouldn't count. CI stops after 50,000 shadowed reads; make it-aa-full
// sets UNDERSTUDY_IT_AA_SHADOWED=1000000.
func TestAAReplica(t *testing.T) {
	if versionsDiffer() {
		t.Skip("the A/A run needs equal majors")
	}
	maxShadowed := envInt(t, "UNDERSTUDY_IT_AA_SHADOWED", 50_000)
	cluster := startDemoCluster(t, demoPrimarySchema)
	proxy := pgtest.StartProxy(t, cluster, map[string]any{
		"run": map[string]any{"warmup": "0s", "max_shadowed": maxShadowed},
	})
	loadgen := pgtest.StartLoadgen(t, proxy.DSN(""), loadgenRate, loadgenClients, 0)
	// About 130 shadowed reads a second at the default rate.
	timeout := time.Duration(maxShadowed/50)*time.Second + 2*time.Minute
	if exitCode := proxy.WaitExit(t, timeout); exitCode != 0 {
		t.Fatalf("proxy exit code %d, want 0", exitCode)
	}
	summary := loadgen.Stop(t)
	t.Logf("loadgen sent %d queries", summary.TotalQueries())
	final := proxy.FinalReport(t)
	checkReportAccounting(t, final)
	logShapes(t, final)

	if final.Counts.Shadowed < maxShadowed {
		t.Errorf("%d shadowed reads, want at least %d", final.Counts.Shadowed, maxShadowed)
	}
	checkNothingConfirmed(t, final)
	t.Logf("A/A: %d shadowed, %d candidates, %d unverified (%.3f), verdict %s %v",
		final.Counts.Shadowed, final.Candidates.Total, final.Candidates.Unverified,
		final.Candidates.UnverifiedFraction, final.Verdict.Result, final.Verdict.Reasons)
	if final.Candidates.UnverifiedFraction > 0.1 {
		t.Errorf("unverified fraction %.3f is above 0.1, so the run doesn't count toward G3", final.Candidates.UnverifiedFraction)
	}
}

// Prefix shadowing (design item 77): every request is a transaction that
// reads two tables, updates one of them, then reads again. The read of the
// table it doesn't write is shadowed at least 80% of the time; the read of
// the table it updates is skipped as own_write, because the shadow would
// usually apply the update first; and the read after the write is skipped
// as after_write.
func TestPrefixShadowing(t *testing.T) {
	cluster := startDemoCluster(t, demoPrimarySchema)
	proxy := pgtest.StartProxy(t, cluster, map[string]any{
		"run": map[string]any{"warmup": "0s"},
	})
	const (
		otherTableSQL = "SELECT id, name FROM customers WHERE id = $1"
		sameTableSQL  = "SELECT id, customer_id FROM accounts WHERE id = $1"
		writeSQL      = "UPDATE accounts SET currency = $2 WHERE id = $1"
		afterWriteSQL = "SELECT id, currency FROM accounts WHERE id = $1"
	)
	// The load stops between transactions, never by cancelling one: pgx
	// closes a connection whose query is cancelled, and the proxy then drops
	// the cut transaction's held reads, which this test's counts don't allow.
	ctx := t.Context()
	loadDeadline := time.Now().Add(30 * time.Second)
	var group sync.WaitGroup
	var loadErrors errorList
	for range 4 {
		conn, err := pgx.Connect(ctx, proxy.DSN(""))
		if err != nil {
			t.Fatal(err)
		}
		group.Go(func() {
			defer func() { _ = conn.Close(context.Background()) }()
			ticker := time.NewTicker(20 * time.Millisecond)
			defer ticker.Stop()
			for time.Now().Before(loadDeadline) {
				<-ticker.C
				account := 1 + rand.IntN(4000)
				// A transaction takes milliseconds. The timeout only ends one
				// that has stalled, so the test fails naming the statement
				// instead of waiting forever.
				transactionContext, stopTransaction := context.WithTimeout(ctx, 10*time.Second)
				err := pgx.BeginFunc(transactionContext, conn, func(transaction pgx.Tx) error {
					if err := readAll(transactionContext, transaction, otherTableSQL, 1+rand.IntN(2000)); err != nil {
						return fmt.Errorf("%s: %w", otherTableSQL, err)
					}
					if err := readAll(transactionContext, transaction, sameTableSQL, account); err != nil {
						return fmt.Errorf("%s: %w", sameTableSQL, err)
					}
					if _, err := transaction.Exec(transactionContext, writeSQL, account, "EUR"); err != nil {
						return fmt.Errorf("%s: %w", writeSQL, err)
					}
					if err := readAll(transactionContext, transaction, afterWriteSQL, account); err != nil {
						return fmt.Errorf("%s: %w", afterWriteSQL, err)
					}
					return nil
				})
				stopTransaction()
				if err != nil {
					loadErrors.add(err)
					return
				}
			}
		})
	}
	group.Wait()
	for _, err := range loadErrors.all() {
		t.Errorf("load: %v", err)
	}
	final := stopProxy(t, proxy)
	logShapes(t, final)

	other := shapeContaining(t, final, "SELECT id, name FROM customers")
	if other.Counts.Seen == 0 || float64(other.Counts.Shadowed) < 0.8*float64(other.Counts.Seen) {
		t.Errorf("reads of the unwritten table: %d of %d shadowed, want at least 80%%", other.Counts.Shadowed, other.Counts.Seen)
	}
	same := shapeContaining(t, final, "SELECT id, customer_id FROM accounts")
	if same.Counts.Shadowed != 0 || same.Counts.Skipped["own_write"] != same.Counts.Seen {
		t.Errorf("reads of the written table: %d shadowed, skipped %v of %d; want all own_write",
			same.Counts.Shadowed, same.Counts.Skipped, same.Counts.Seen)
	}
	after := shapeContaining(t, final, "SELECT id, currency FROM accounts")
	if after.Counts.Shadowed != 0 || after.Counts.Skipped["after_write"] != after.Counts.Seen {
		t.Errorf("reads after the write: %d shadowed, skipped %v of %d; want all after_write",
			after.Counts.Shadowed, after.Counts.Skipped, after.Counts.Seen)
	}
}

func readAll(ctx context.Context, transaction pgx.Tx, sql string, arguments ...any) error {
	rows, err := transaction.Query(ctx, sql, arguments...)
	if err != nil {
		return err
	}
	for rows.Next() {
	}
	rows.Close()
	return rows.Err()
}

// checkNothingConfirmed fails on any confirmed mismatch in the report.
func checkNothingConfirmed(t *testing.T, final report.Report) {
	t.Helper()
	for _, shape := range final.Shapes {
		for _, class := range []string{"value", "row_count", "error", "column_shape"} {
			if shape.Classes[class] != 0 {
				t.Errorf("shape %q confirmed %d %s mismatches", shape.SQL, shape.Classes[class], class)
			}
		}
	}
}

// shapeContaining returns the report's shape whose SQL contains text.
func shapeContaining(t *testing.T, final report.Report, text string) report.Shape {
	t.Helper()
	for _, shape := range final.Shapes {
		if strings.Contains(shape.SQL, text) {
			return shape
		}
	}
	t.Fatalf("the report has no shape containing %q", text)
	return report.Shape{}
}

func changedColumn(example *report.Example, name string) *report.ColumnChange {
	for i := range example.Columns {
		if example.Columns[i].Name == name && example.Columns[i].IsChanged {
			return &example.Columns[i]
		}
	}
	return nil
}

// logShapes logs each shape's counts and classes, for reading a failure.
func logShapes(t *testing.T, final report.Report) {
	t.Helper()
	t.Logf("verdict %s %v; counts %+v; candidates %+v", final.Verdict.Result, final.Verdict.Reasons, final.Counts, final.Candidates)
	for _, shape := range final.Shapes {
		t.Logf("shape %q: counts %+v classes %v", shape.SQL, shape.Counts, shape.Classes)
	}
}

// envInt reads a positive whole number from the environment.
func envInt(t *testing.T, name string, fallback int64) int64 {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	number, err := strconv.ParseInt(value, 10, 64)
	if err != nil || number <= 0 {
		t.Fatalf("%s=%q: want a positive whole number", name, value)
	}
	return number
}

// G5: under the load generator at 2,000 queries a second with the planted
// defects, the recheck role's primary time in pg_stat_statements is at most
// 1% of the client role's, and the sampler's and catalog's queries (the
// catalog role) stay within their rate caps: one sample per
// wal.sample_interval, plus the catalog refreshes.
//
//	UNDERSTUDY_IT_G5_SECONDS  load time (default 600)
func TestPrimaryLoad(t *testing.T) {
	if !versionsDiffer() {
		t.Skip("planted defects run on pairs with different majors")
	}
	cluster := startDemoCluster(t, demoShadowSchema)
	proxy := pgtest.StartProxy(t, cluster, map[string]any{
		"run": map[string]any{"warmup": "0s"},
	})
	cluster.ExecPrimary(t, "SELECT pg_stat_statements_reset()")
	loadTime := envDuration(t, "UNDERSTUDY_IT_G5_SECONDS", 600*time.Second)
	summary := pgtest.RunLoadgen(t, proxy.DSN(""), 2000, 32, loadTime)
	t.Logf("loadgen sent %d queries, %d errors", summary.TotalQueries(), summary.TotalErrors())
	final := stopProxy(t, proxy)
	t.Logf("verdict %s %v; counts %+v; primary load %+v", final.Verdict.Result, final.Verdict.Reasons, final.Counts, final.PrimaryLoad)

	client := primaryRoleLoad(t, cluster, pgtest.Superuser)
	recheck := primaryRoleLoad(t, cluster, pgtest.RoleRecheck)
	catalogRole := primaryRoleLoad(t, cluster, pgtest.RoleCatalog)
	t.Logf("pg_stat_statements: client %.0f ms in %d calls; recheck %.0f ms in %d calls; catalog %.0f ms in %d calls",
		client.milliseconds, client.calls, recheck.milliseconds, recheck.calls, catalogRole.milliseconds, catalogRole.calls)
	if client.milliseconds == 0 {
		t.Fatal("pg_stat_statements recorded no client time")
	}
	if fraction := recheck.milliseconds / client.milliseconds; fraction > 0.01 {
		t.Errorf("rechecks took %.2f%% of the client role's primary time, want at most 1%%", 100*fraction)
	}
	// 100 samples a second at the default wal.sample_interval, and a few
	// queries per catalog refresh each minute.
	if rate := float64(catalogRole.calls) / loadTime.Seconds(); rate > 110 {
		t.Errorf("catalog role ran %.1f queries a second, want at most 110", rate)
	}
}

type roleLoad struct {
	milliseconds float64
	calls        int64
}

func primaryRoleLoad(t *testing.T, cluster *pgtest.Cluster, role string) roleLoad {
	t.Helper()
	value := cluster.QueryPrimaryValue(t, `
SELECT coalesce(sum(s.total_exec_time), 0)::text || ' ' || coalesce(sum(s.calls), 0)::text
FROM pg_stat_statements s JOIN pg_roles r ON r.oid = s.userid
WHERE r.rolname = '`+role+`'`)
	var load roleLoad
	if _, err := fmt.Sscan(value, &load.milliseconds, &load.calls); err != nil {
		t.Fatalf("pg_stat_statements for %s: %q: %v", role, value, err)
	}
	return load
}
