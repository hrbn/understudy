//go:build integration

package integration

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hrbn/understudy/internal/compare"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/pgtest"
	"github.com/hrbn/understudy/internal/recheck"
	"github.com/hrbn/understudy/internal/wal"
)

// The milestone 0 harness. It runs the first pass and the recheck against a
// real primary and shadow, under writes at set rates, for each progress
// source candidate, and logs what each scenario confirmed, dismissed and
// left unresolved. Settings:
//
//	UNDERSTUDY_M0_SECONDS          length of each scenario (default 20)
//	UNDERSTUDY_M0_DATA_DIR         if set, CSV results are written there
//	UNDERSTUDY_M0_SAMPLE_INTERVAL  wal.sample_interval for the stamps (default 100ms)
//	UNDERSTUDY_M0_POLL_INTERVAL    gate.progress_poll_interval (default 50ms)
//	UNDERSTUDY_M0_CONFIRM_DELAY    recheck.confirm_delay (default 100ms)
//	UNDERSTUDY_M0_SECOND_CONFIRM_DELAY recheck.second_confirm_delay (default 1s)
const (
	hotRows   = 2000   // ledger ids 1..hotRows are written by the writer
	coldFirst = 100001 // ledger ids from here on are never written
	coldLast  = 101000
	plantedID = 100500
	accounts  = 200
	readers   = 16
	stampAge  = 30 * time.Second // gate.max_age
	maxRounds = 3
	// largeProbeEvery makes every 25th probe a streamed transaction.
	largeProbeEvery = 25
	sessionTimeZone = "UTC"
)

type scenario struct {
	name          string
	writeRate     int
	isSyncOff     bool // writers run with synchronous_commit = off
	hasQueueReads bool
	hasPlanted    bool
	lagPause      time.Duration // replication paused this long, a quarter of the way in
	// isLagOnly scenarios must confirm zero mismatches.
	isLagOnly bool
}

func scenarios() []scenario {
	return []scenario{
		{name: "lag-only", writeRate: 100, isLagOnly: true},
		{name: "lag-only", writeRate: 1000, isLagOnly: true},
		{name: "lag-only", writeRate: 5000, isLagOnly: true},
		{name: "synchronous-commit-off", writeRate: 1000, isSyncOff: true, isLagOnly: true},
		{name: "lag-injection", writeRate: 1000, lagPause: 10 * time.Second, isLagOnly: true},
		{name: "queue-table", writeRate: 1000, hasQueueReads: true},
		{name: "planted-change", writeRate: 1000, hasPlanted: true},
	}
}

// controlSource names the negative control for the never-ahead check.
const controlSource = "control-insert-position"

// insertPositionSource reports the primary's current insert position as if
// the shadow had applied it. It's deliberately wrong.
type insertPositionSource struct {
	reader *InsertPositionReader
}

func (s *insertPositionSource) Applied(ctx context.Context) (model.LSN, error) {
	return s.reader.CurrentInsertLSN(ctx)
}

// tally collects one scenario's outcomes.
type tally struct {
	mu               sync.Mutex
	reads            int
	matched          int
	droppedAtGate    int
	firstPassFailed  int
	candidates       int
	classCounts      map[outcome.Class]int
	unresolvedReason map[string]int
	// lagConfirmations describes each confirmed mismatch in a lag-only
	// scenario by its rows, so a failure shows which side was ahead.
	lagConfirmations []string
	plantedReads     int
	plantedConfirmed int
	// plantedUnresolved counts planted reads whose recheck didn't finish,
	// by reason. plantedDismissed counts planted reads that matched or
	// ended in any class other than Value or Unresolved.
	plantedUnresolved map[string]int
	plantedDismissed  int
	recheckPrimary    time.Duration
	rounds            int
	clientPrimary     time.Duration
	gateWaits         []time.Duration
	stampWaits        []time.Duration
	costs             scenarioCosts
}

func newTally() *tally {
	return &tally{
		classCounts:       map[outcome.Class]int{},
		unresolvedReason:  map[string]int{},
		plantedUnresolved: map[string]int{},
	}
}

func (t *tally) confirmed() int {
	return t.classCounts[outcome.Value] + t.classCounts[outcome.RowCount] + t.classCounts[outcome.Error]
}

// probeLog records each probe row's id with the insert position read right
// after its commit, which is at or past the commit record.
type probeLog struct {
	mu      sync.Mutex
	ids     []int64
	lsns    []model.LSN
	lastLSN model.LSN
}

func (p *probeLog) add(id int64, lsn model.LSN) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ids = append(p.ids, id)
	p.lsns = append(p.lsns, lsn)
	p.lastLSN = lsn
}

// newestAtOrBelow returns the largest probe id whose recorded position is at
// or below applied, or 0.
func (p *probeLog) newestAtOrBelow(applied model.LSN) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	index := sort.Search(len(p.lsns), func(i int) bool { return p.lsns[i] > applied })
	if index == 0 {
		return 0
	}
	return p.ids[index-1]
}

// neverAheadResult is one source's never-ahead check.
type neverAheadResult struct {
	checks     int
	noProgress int
	violations int
	firstError string
}

type chargeRecorder struct {
	mu     sync.Mutex
	byKind map[string]time.Duration
}

func (c *chargeRecorder) Charge(kind string, d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.byKind[kind] += d
}

func (c *chargeRecorder) total(kind string) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.byKind[kind]
}

type harness struct {
	t                  *testing.T
	cluster            *pgtest.Cluster
	sampler            *wal.Sampler
	samplerCharges     *chargeRecorder
	watcherBySource    map[string]*ProgressWatcher
	probes             *probeLog
	isProbePaused      atomic.Bool
	scenarioLength     time.Duration
	confirmDelay       time.Duration
	secondConfirmDelay time.Duration
}

// durationSetting reads a positive duration from the environment.
func durationSetting(t *testing.T, name string, fallback time.Duration) time.Duration {
	t.Helper()
	text := os.Getenv(name)
	if text == "" {
		return fallback
	}
	value, err := time.ParseDuration(text)
	if err != nil || value <= 0 {
		t.Fatalf("%s=%q isn't a positive duration", name, text)
	}
	return value
}

func scenarioLength(t *testing.T) time.Duration {
	if text := os.Getenv("UNDERSTUDY_M0_SECONDS"); text != "" {
		seconds, err := strconv.Atoi(text)
		if err != nil || seconds <= 0 {
			t.Fatalf("UNDERSTUDY_M0_SECONDS=%q isn't a positive integer", text)
		}
		return time.Duration(seconds) * time.Second
	}
	return 20 * time.Second
}

func TestRecheckHarness(t *testing.T) {
	cluster := pgtest.Start(t, pgtest.Options{
		PrimarySchema:   "test/integration/testdata/m0.sql",
		PrimarySettings: []string{"max_connections=200", "logical_decoding_work_mem=64kB"},
	})
	t.Logf("primary %s, shadow %s", cluster.PrimaryVersion, cluster.ShadowVersion)
	seed(t, cluster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var background sync.WaitGroup
	defer background.Wait()
	defer cancel()

	h := &harness{
		t:                  t,
		cluster:            cluster,
		samplerCharges:     &chargeRecorder{byKind: map[string]time.Duration{}},
		watcherBySource:    map[string]*ProgressWatcher{},
		confirmDelay:       durationSetting(t, "UNDERSTUDY_M0_CONFIRM_DELAY", 100*time.Millisecond),
		secondConfirmDelay: durationSetting(t, "UNDERSTUDY_M0_SECOND_CONFIRM_DELAY", time.Second),
		probes:             &probeLog{},
		scenarioLength:     scenarioLength(t),
	}
	h.sampler = wal.NewSampler(
		&InsertPositionReader{Connection: pgtest.Connect(t, cluster.PrimaryDSN(t, pgtest.RoleCatalog))},
		model.RealClock{}, h.samplerCharges,
		wal.SamplerConfig{Interval: durationSetting(t, "UNDERSTUDY_M0_SAMPLE_INTERVAL", 100*time.Millisecond), IdleInterval: 10 * time.Second})
	background.Go(func() { h.sampler.Run(ctx) })

	shadowVersion, err := strconv.Atoi(cluster.QueryShadowValue(t, "SHOW server_version_num"))
	if err != nil {
		t.Fatal(err)
	}
	newSource := map[string]func() wal.ProgressSource{
		"subscription": func() wal.ProgressSource {
			return &SubscriptionProgress{
				Connection:       pgtest.Connect(t, cluster.ShadowDSN(t, pgtest.RoleCatalog)),
				Subscription:     pgtest.Subscription,
				ShadowVersionNum: shadowVersion,
			}
		},
		"slot": func() wal.ProgressSource {
			return &SlotProgress{Connection: pgtest.Connect(t, cluster.PrimaryDSN(t, pgtest.RoleCatalog)), Slot: pgtest.Subscription}
		},
	}
	sources := []string{"subscription", "slot"}
	for _, name := range sources {
		watcher := NewProgressWatcher(newSource[name](), durationSetting(t, "UNDERSTUDY_M0_POLL_INTERVAL", 50*time.Millisecond), time.Second)
		h.watcherBySource[name] = watcher
		background.Go(func() { watcher.Run(ctx) })
	}

	// The probe writer and the never-ahead checks run for the whole harness,
	// so they cover every scenario, including lag injection and
	// synchronous_commit = off.
	probeDSN := cluster.PrimaryDSN(t, "")
	background.Go(func() { h.writeProbes(ctx, probeDSN) })
	// The control source reports the primary's insert position, which is
	// ahead of the shadow whenever writes are in flight. The check must
	// catch it, or zero violations for the real sources says nothing.
	newSource[controlSource] = func() wal.ProgressSource {
		return &insertPositionSource{reader: &InsertPositionReader{Connection: pgtest.Connect(t, cluster.PrimaryDSN(t, pgtest.RoleCatalog))}}
	}
	neverAhead := map[string]*neverAheadResult{}
	var neverAheadDone sync.WaitGroup
	for _, name := range append(sources, controlSource) {
		result := &neverAheadResult{}
		neverAhead[name] = result
		source := newSource[name]()
		shadow := pgtest.Connect(t, cluster.ShadowDSN(t, ""))
		neverAheadDone.Go(func() { h.checkNeverAhead(ctx, source, shadow, result) })
	}

	var rows [][]string
	tallies := map[string][]*tally{}
	for _, name := range sources {
		for _, scenario := range scenarios() {
			result := h.runScenario(ctx, name, scenario)
			tallies[name] = append(tallies[name], result)
			rows = append(rows, h.resultRow(name, scenario, result))
		}
	}

	idleRows := [][]string{}
	idleWaits := map[string][]idleWait{}
	idleConnection := pgtest.Connect(t, cluster.PrimaryDSN(t, ""))
	for _, name := range sources {
		waits := h.measureIdle(ctx, name, idleConnection)
		idleWaits[name] = waits
		for i, wait := range waits {
			idleRows = append(idleRows, []string{name, strconv.Itoa(i + 1), strconv.FormatBool(wait.afterWrite), millis(wait.stamp), millis(wait.gate)})
		}
	}

	cancel()
	neverAheadDone.Wait()

	header := resultHeader()
	t.Logf("%v", header)
	for _, row := range rows {
		t.Logf("%v", row)
	}
	neverAheadRows := [][]string{}
	for _, name := range append(sources, controlSource) {
		result := neverAhead[name]
		t.Logf("never-ahead %s: %d checks, %d without progress, %d violations %s", name, result.checks, result.noProgress, result.violations, result.firstError)
		neverAheadRows = append(neverAheadRows, []string{name, strconv.Itoa(result.checks), strconv.Itoa(result.noProgress), strconv.Itoa(result.violations)})
	}
	for _, name := range sources {
		for _, wait := range idleWaits[name] {
			t.Logf("idle %s: after write %v, stamp %v, gate %v", name, wait.afterWrite, wait.stamp, wait.gate)
		}
	}
	h.writeCSV("results", header, rows)
	h.writeCSV("never-ahead", []string{"source", "checks", "no_progress", "violations"}, neverAheadRows)
	h.writeCSV("idle", []string{"source", "attempt", "after_write", "stamp_ms", "gate_wait_ms"}, idleRows)
	t.Logf("streamed transactions decoded for the slot: %s", cluster.QueryPrimaryValue(t,
		"SELECT stream_txns FROM pg_stat_replication_slots WHERE slot_name = '"+pgtest.Subscription+"'"))

	if neverAhead[controlSource].violations == 0 {
		t.Errorf("the never-ahead check found no violations for the control source, so it can't detect a source that runs ahead")
	}

	// A source passes milestone 0 when it never reports a position the
	// shadow hasn't applied, lag alone never confirms a mismatch, the
	// planted change is never dismissed as lag, and an idle primary's stamp
	// passes within gate.max_age. A planted read may end unresolved only
	// because a recheck query failed or timed out (a loaded CI runner can
	// push a point read past its timeout), and only rarely.
	passing := []string{}
	for _, name := range sources {
		failures := []string{}
		if neverAhead[name].violations > 0 {
			failures = append(failures, fmt.Sprintf("%d never-ahead violations", neverAhead[name].violations))
		}
		if neverAhead[name].checks == 0 {
			failures = append(failures, "no never-ahead checks ran")
		}
		for i, scenario := range scenarios() {
			result := tallies[name][i]
			if scenario.isLagOnly && result.confirmed() > 0 {
				failures = append(failures, fmt.Sprintf("%s at %d/s confirmed %d mismatches", scenario.name, scenario.writeRate, result.confirmed()))
			}
			if scenario.hasPlanted {
				failures = append(failures, plantedFailures(result)...)
			}
		}
		for _, wait := range idleWaits[name] {
			if wait.gate > stampAge {
				failures = append(failures, fmt.Sprintf("idle stamp passed after %v", wait.gate))
			}
		}
		if len(failures) == 0 {
			passing = append(passing, name)
			t.Logf("source %s: passes", name)
		} else {
			t.Logf("source %s: fails: %v", name, failures)
		}
	}
	if len(passing) == 0 {
		t.Fatalf("no progress source passes milestone 0")
	}
	if !slices.Contains(passing, "subscription") {
		t.Errorf("the subscription source fails; the design picks it when both pass")
	}
}

func seed(t *testing.T, cluster *pgtest.Cluster) {
	t.Helper()
	cluster.ExecPrimary(t, fmt.Sprintf(`
INSERT INTO ledger (id, account_id, amount)
SELECT id, id %% %d, round((id * 1.37)::numeric, 2)
FROM (SELECT generate_series(1, %d) AS id UNION ALL SELECT generate_series(%d, %d)) AS ids`,
		accounts, hotRows, coldFirst, coldLast))
	cluster.ExecPrimary(t, "INSERT INTO bulk (id, counter, filler) SELECT id, 0, repeat('x', 100) FROM generate_series(1, 1000) AS id")
	want := strconv.Itoa(hotRows + coldLast - coldFirst + 1)
	deadline := time.Now().Add(time.Minute)
	for cluster.QueryShadowValue(t, "SELECT count(*) FROM ledger") != want {
		if time.Now().After(deadline) {
			t.Fatal("seed rows didn't reach the shadow")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (h *harness) runScenario(ctx context.Context, source string, scenario scenario) *tally {
	t := h.t
	label := fmt.Sprintf("%s %s at %d/s", source, scenario.name, scenario.writeRate)
	t.Logf("start %s", label)
	if scenario.hasPlanted {
		h.cluster.ExecShadow(t, fmt.Sprintf("UPDATE ledger SET amount = amount + 1 WHERE id = %d", plantedID))
		defer h.cluster.ExecShadow(t, fmt.Sprintf("UPDATE ledger SET amount = amount - 1 WHERE id = %d", plantedID))
	}

	result := newTally()
	budget := &AdmitAllBudget{TimeoutFactor: 4, MinTimeout: 10 * time.Millisecond, MaxTimeout: 5 * time.Second}
	watcher := h.watcherBySource[source]
	_, _, pollTimeBefore := watcher.Stats()
	samplerBefore := h.samplerCharges.total("sampler")

	// Connections live for one scenario, so scenarios don't add up past
	// max_connections.
	connections := &scenarioConnections{}
	defer connections.closeAll()
	stopCtx, stop := context.WithCancel(ctx)
	var writes atomic.Int64
	var writeTime atomic.Int64
	var workers sync.WaitGroup
	h.startWriters(stopCtx, &workers, connections, scenario, &writes, &writeTime)
	for range readers {
		primary := connections.open(t, h.cluster.PrimaryDSN(t, ""))
		recheckPrimary := connections.open(t, h.cluster.PrimaryDSN(t, pgtest.RoleRecheck))
		shadow := connections.open(t, h.cluster.ShadowDSN(t, pgtest.RoleShadow))
		workers.Go(func() {
			h.read(ctx, stopCtx, scenario, watcher, budget, result, primary, recheckPrimary, shadow)
		})
	}

	started := time.Now()
	if scenario.lagPause > 0 {
		time.Sleep(h.scenarioLength / 4)
		h.cluster.PauseReplication(t)
		time.Sleep(scenario.lagPause)
		h.cluster.ResumeReplication(t)
	}
	time.Sleep(time.Until(started.Add(h.scenarioLength)))
	stop()
	workers.Wait()
	elapsed := time.Since(started)

	_, _, pollTimeAfter := watcher.Stats()
	result.mu.Lock()
	defer result.mu.Unlock()
	// A zero keeps percentiles defined for empty runs.
	result.gateWaits = append(result.gateWaits, 0)
	result.stampWaits = append(result.stampWaits, 0)
	slices.Sort(result.gateWaits)
	slices.Sort(result.stampWaits)
	result.costs = scenarioCosts{
		elapsed:        elapsed,
		writes:         writes.Load(),
		writeTime:      time.Duration(writeTime.Load()),
		samplerTime:    h.samplerCharges.total("sampler") - samplerBefore,
		progressTime:   pollTimeAfter - pollTimeBefore,
		chargesPrimary: source == "slot",
	}
	t.Logf("done %s: %d reads, %d candidates, %d confirmed, classes %v", label, result.reads, result.candidates, result.confirmed(), result.classCounts)
	for reason, count := range result.unresolvedReason {
		t.Logf("  unresolved %d: %s", count, reason)
	}
	for _, confirmation := range result.lagConfirmations {
		t.Logf("  confirmed lag-only difference: %s", confirmation)
	}
	if scenario.hasPlanted {
		t.Logf("  planted: %d reads, %d confirmed, %d dismissed, unresolved %v",
			result.plantedReads, result.plantedConfirmed, result.plantedDismissed, result.plantedUnresolved)
	}
	return result
}

// maxPlantedUnresolvedFraction bounds planted reads that end unresolved
// because a recheck query failed. CI runners showed up to 0.9%.
const maxPlantedUnresolvedFraction = 0.02

// plantedFailures checks the planted-change scenario: no planted read is
// dismissed, every unresolved one failed on a query rather than seeing the
// data change (a row nothing writes can't keep changing), and unresolved
// reads stay rare.
func plantedFailures(result *tally) []string {
	failures := []string{}
	if result.plantedReads == 0 {
		return append(failures, "no planted reads ran")
	}
	if result.plantedDismissed > 0 {
		failures = append(failures, fmt.Sprintf("%d of %d planted reads were dismissed", result.plantedDismissed, result.plantedReads))
	}
	unresolvedCount := 0
	for reason, count := range result.plantedUnresolved {
		unresolvedCount += count
		if !isQueryFailureReason(reason) {
			failures = append(failures, fmt.Sprintf("%d planted reads unresolved: %s", count, reason))
		}
	}
	if float64(unresolvedCount) > maxPlantedUnresolvedFraction*float64(result.plantedReads) {
		failures = append(failures, fmt.Sprintf("%d of %d planted reads unresolved", unresolvedCount, result.plantedReads))
	}
	if result.plantedConfirmed+unresolvedCount+result.plantedDismissed != result.plantedReads {
		failures = append(failures, "planted counts don't add up")
	}
	return failures
}

func isQueryFailureReason(reason string) bool {
	for _, prefix := range []string{"primary recheck failed", "primary confirming reread failed", "primary second confirming reread failed", "shadow recheck failed", "stamp failed"} {
		if strings.HasPrefix(reason, prefix) {
			return true
		}
	}
	return false
}

// scenarioCosts holds a scenario's write load and the proxy's fixed costs.
type scenarioCosts struct {
	elapsed        time.Duration
	writes         int64
	writeTime      time.Duration
	samplerTime    time.Duration
	progressTime   time.Duration
	chargesPrimary bool
}

func (h *harness) startWriters(ctx context.Context, workers *sync.WaitGroup, connections *scenarioConnections, scenario scenario, writes, writeTime *atomic.Int64) {
	t := h.t
	workerCount := min(max(scenario.writeRate/100, 1), 32)
	interval := time.Duration(float64(time.Second) * float64(workerCount) / float64(scenario.writeRate))
	for range workerCount {
		connection := connections.open(t, h.cluster.PrimaryDSN(t, ""))
		if scenario.isSyncOff {
			if _, err := connection.Exec(ctx, "SET synchronous_commit = off").ReadAll(); err != nil {
				t.Fatal(err)
			}
		}
		workers.Go(func() {
			random := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
			next := time.Now()
			for ctx.Err() == nil {
				started := time.Now()
				if err := writeOnce(ctx, connection, random); err == nil {
					writes.Add(1)
					writeTime.Add(int64(time.Since(started)))
				}
				next = next.Add(interval)
				if wait := time.Until(next); wait > 0 {
					select {
					case <-ctx.Done():
					case <-time.After(wait):
					}
				} else if wait < -time.Second {
					next = time.Now() // fell behind; don't burst to catch up
				}
			}
		})
	}
}

// scenarioConnections are closed when their scenario ends.
type scenarioConnections struct {
	opened []*pgconn.PgConn
}

func (c *scenarioConnections) open(t *testing.T, dsn string) *pgconn.PgConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	connection, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	c.opened = append(c.opened, connection)
	return connection
}

func (c *scenarioConnections) closeAll() {
	for _, connection := range c.opened {
		_ = connection.Close(context.Background())
	}
}

// writeOnce makes one write: mostly point updates on the hot ledger rows,
// plus queue inserts and queue rows marked done.
func writeOnce(ctx context.Context, connection *pgconn.PgConn, random *rand.Rand) error {
	var sql string
	var params [][]byte
	switch choice := random.Float64(); {
	case choice < 0.7:
		sql = "UPDATE ledger SET amount = amount + 0.01, version = version + 1, updated_at = now() WHERE id = $1"
		params = [][]byte{[]byte(strconv.Itoa(1 + random.IntN(hotRows)))}
	case choice < 0.9:
		sql = "INSERT INTO queue (status, payload) VALUES ('pending', 'job')"
	default:
		sql = `UPDATE queue SET status = 'done'
WHERE id = (SELECT id FROM queue WHERE status = 'pending' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)`
	}
	_, err := connection.ExecParams(ctx, sql, params, nil, nil, nil).Close()
	return err
}

type readQuery struct {
	query     model.Query
	isPlanted bool
}

func pickQuery(random *rand.Rand, scenario scenario) readQuery {
	settings := []model.Setting{{Name: "TimeZone", Value: sessionTimeZone}}
	choice := random.Float64()
	if scenario.hasPlanted && choice < 0.2 {
		return readQuery{isPlanted: true, query: model.Query{
			SQL:      fmt.Sprintf("SELECT id, amount, version FROM ledger WHERE id = %d", plantedID),
			Settings: settings, Shape: "planted",
		}}
	}
	if scenario.hasQueueReads && choice < 0.5 {
		return readQuery{query: model.Query{
			SQL:      "SELECT status, count(*) FROM queue GROUP BY status ORDER BY status",
			Settings: settings, Shape: "queue_counts",
		}}
	}
	id := []byte(strconv.Itoa(1 + random.IntN(hotRows)))
	switch choice := random.Float64(); {
	case choice < 0.45:
		return readQuery{query: model.Query{
			SQL:    "SELECT id, account_id, amount, version, updated_at FROM ledger WHERE id = $1",
			Params: [][]byte{id}, Settings: settings, Shape: "point_text",
		}}
	case choice < 0.6:
		return readQuery{query: model.Query{
			SQL:    "SELECT id, account_id, amount, version, updated_at FROM ledger WHERE id = $1",
			Params: [][]byte{id}, ResultFormats: []int16{1}, Settings: settings, Shape: "point_binary",
		}}
	default:
		return readQuery{query: model.Query{
			SQL:      "SELECT account_id, sum(amount) AS total, count(*) AS row_count FROM ledger WHERE account_id = $1 GROUP BY account_id",
			Params:   [][]byte{[]byte(strconv.Itoa(random.IntN(accounts)))},
			Settings: settings, Shape: "account_total",
		}}
	}
}

// read runs first passes until stopCtx ends. Queries run under ctx, so a
// read in progress when the scenario stops still finishes its recheck.
func (h *harness) read(ctx, stopCtx context.Context, scenario scenario, watcher *ProgressWatcher, budget *AdmitAllBudget, result *tally, primaryConnection, recheckConnection, shadowConnection *pgconn.PgConn) {
	primary := &PrimaryQuerier{Runner: JobRunner{Connection: primaryConnection, LockTimeout: time.Second}}
	shadow := &ShadowQuerier{
		Runner:           JobRunner{Connection: shadowConnection, LockTimeout: time.Second},
		Progress:         watcher,
		MaxWait:          stampAge,
		StatementTimeout: 5 * time.Second,
	}
	round := &recheck.Round{
		Primary:      &PrimaryQuerier{Runner: JobRunner{Connection: recheckConnection, LockTimeout: time.Second}},
		Shadow:       shadow,
		Stamper:      h.sampler,
		Budget:       budget,
		Clock:        model.RealClock{},
		MaxRounds:    maxRounds,
		ConfirmDelay: h.confirmDelay, SecondConfirmDelay: h.secondConfirmDelay,
	}
	random := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	for stopCtx.Err() == nil {
		picked := pickQuery(random, scenario)
		p0, err := primary.Query(ctx, picked.query, 5*time.Second)
		if err != nil {
			result.add(func(counts *tally) { counts.firstPassFailed++ })
			continue
		}
		stamp, err := h.sampler.Stamp(ctx, p0.Completed)
		if err != nil {
			result.add(func(counts *tally) { counts.firstPassFailed++ })
			continue
		}
		stampWait := time.Since(p0.Completed)
		shadowResult, err := shadow.Query(ctx, picked.query, stamp)
		gateWait := shadow.LastWait
		switch {
		case errors.Is(err, ErrGateTimeout):
			result.add(func(counts *tally) {
				counts.reads++
				counts.droppedAtGate++
				counts.gateWaits = append(counts.gateWaits, gateWait)
				counts.stampWaits = append(counts.stampWaits, stampWait)
			})
			continue
		case err != nil:
			result.add(func(counts *tally) { counts.firstPassFailed++ })
			continue
		case shadowResult.SQLSTATE.Failed() && compare.Classify(shadowResult.SQLSTATE) != compare.QueryError:
			// The shadow worker counts these as shadow_timeout or
			// shadow_failed and never offers them for recheck.
			result.add(func(counts *tally) { counts.firstPassFailed++ })
			continue
		}
		if compare.Equal(p0, shadowResult, compare.AllowNone) {
			result.add(func(counts *tally) {
				counts.reads++
				counts.matched++
				counts.clientPrimary += p0.Duration
				counts.gateWaits = append(counts.gateWaits, gateWait)
				counts.stampWaits = append(counts.stampWaits, stampWait)
				if picked.isPlanted {
					counts.plantedReads++
					counts.plantedDismissed++
				}
			})
			continue
		}
		resolution := round.Run(ctx, model.Candidate{Query: picked.query, P0: p0, S: shadowResult, Stamp: stamp}, 0)
		result.add(func(counts *tally) {
			counts.reads++
			counts.candidates++
			counts.clientPrimary += p0.Duration
			counts.gateWaits = append(counts.gateWaits, gateWait)
			counts.stampWaits = append(counts.stampWaits, stampWait)
			counts.classCounts[resolution.Class]++
			counts.recheckPrimary += resolution.PrimaryTime
			counts.rounds += resolution.Rounds
			if resolution.Class == outcome.Unresolved {
				counts.unresolvedReason[resolution.Reason]++
			}
			if scenario.isLagOnly && resolution.Example != nil {
				counts.lagConfirmations = append(counts.lagConfirmations, fmt.Sprintf(
					"%s: P0 %s, S %s, P2 %s (rounds %d)", picked.query.SQL, describeRows(p0),
					describeRows(resolution.Example.Shadow), describeRows(resolution.Example.Primary), resolution.Rounds))
			}
			if picked.isPlanted {
				counts.plantedReads++
				switch resolution.Class {
				case outcome.Value:
					counts.plantedConfirmed++
				case outcome.Unresolved:
					counts.plantedUnresolved[resolution.Reason]++
				default:
					counts.plantedDismissed++
				}
			}
		})
	}
}

// describeRows prints a result's rows, or its SQLSTATE, for a log line.
func describeRows(result model.Result) string {
	if result.SQLSTATE.Failed() {
		return "error " + string(result.SQLSTATE)
	}
	rows := make([]string, len(result.Rows))
	for i, row := range result.Rows {
		values := make([]string, len(row))
		for j, value := range row {
			values[j] = string(value)
		}
		rows[i] = "(" + strings.Join(values, ", ") + ")"
	}
	return "[" + strings.Join(rows, " ") + "]"
}

func (t *tally) add(update func(*tally)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	update(t)
}

// writeProbes inserts probe rows with increasing ids, one at a time, and
// records the insert position after each commit.
func (h *harness) writeProbes(ctx context.Context, dsn string) {
	connection, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		return
	}
	defer func() { _ = connection.Close(context.Background()) }()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for id := int64(1); ctx.Err() == nil; id++ {
		for h.isProbePaused.Load() && ctx.Err() == nil {
			time.Sleep(10 * time.Millisecond)
		}
		if err := writeProbe(ctx, connection, id); err != nil {
			return
		}
		lsn, err := queryLSN(ctx, connection, "SELECT pg_current_wal_insert_lsn()::text", nil)
		if err != nil {
			return
		}
		h.probes.add(id, lsn)
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

// writeProbe commits one probe row. Every largeProbeEvery-th probe commits
// in the same transaction as an update of every bulk row, about 150 kB of
// changes. The primary's logical_decoding_work_mem is 64 kB, so those
// transactions are streamed, and applied in parallel on subscribers that
// default to streaming = parallel.
func writeProbe(ctx context.Context, connection *pgconn.PgConn, id int64) error {
	idText := strconv.FormatInt(id, 10)
	if id%largeProbeEvery != 0 {
		_, err := connection.ExecParams(ctx, "INSERT INTO probe (id) VALUES ($1)", [][]byte{[]byte(idText)}, nil, nil, nil).Close()
		return err
	}
	_, err := connection.Exec(ctx, "BEGIN; UPDATE bulk SET counter = counter + 1; INSERT INTO probe (id) VALUES ("+idText+"); COMMIT").ReadAll()
	return err
}

// checkNeverAhead polls a source and, right after each poll, checks that
// every probe row recorded at or below the reported position is already
// readable on the shadow. The shadow only moves forward, so a row missing
// after the poll means the source reported a position not yet applied.
func (h *harness) checkNeverAhead(ctx context.Context, source wal.ProgressSource, shadow *pgconn.PgConn, result *neverAheadResult) {
	for ctx.Err() == nil {
		applied, err := source.Applied(ctx)
		switch {
		case errors.Is(err, wal.ErrNoProgress):
			result.noProgress++
		case err != nil:
		default:
			if newest := h.probes.newestAtOrBelow(applied); newest > 0 {
				reader := shadow.ExecParams(ctx, "SELECT count(*) FROM probe WHERE id = $1", [][]byte{[]byte(strconv.FormatInt(newest, 10))}, nil, nil, nil)
				visible := false
				for reader.NextRow() {
					visible = string(reader.Values()[0]) == "1"
				}
				if _, err := reader.Close(); err == nil {
					result.checks++
					if !visible {
						result.violations++
						if result.firstError == "" {
							result.firstError = fmt.Sprintf("(first: applied %s, probe %d not visible)", applied, newest)
						}
					}
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// idleWait is one idle-primary measurement.
type idleWait struct {
	// afterWrite is true when one commit came right before the stamp, after
	// an idle period; false when nothing was written since the idle period
	// began.
	afterWrite bool
	stamp      time.Duration // from the commit (or start) to the stamp
	gate       time.Duration // from the stamp until the source passed it
}

// measureIdle pauses the probe writer, the last source of writes once the
// scenarios are over, so the primary is idle: neither the sampler nor the
// progress polls write WAL. Each attempt waits idleGap, then either commits
// one row and stamps after the commit, which is the case a lightly loaded
// primary sees, or stamps with no write at all.
func (h *harness) measureIdle(ctx context.Context, source string, connection *pgconn.PgConn) []idleWait {
	const idleGap = 5 * time.Second
	watcher := h.watcherBySource[source]
	waits := []idleWait{}
	h.isProbePaused.Store(true)
	defer h.isProbePaused.Store(false)
	for attempt := range 8 {
		time.Sleep(idleGap)
		afterWrite := attempt%4 != 3
		started := time.Now()
		if afterWrite {
			if _, err := connection.Exec(ctx, "INSERT INTO queue (status, payload) VALUES ('idle', 'idle')").ReadAll(); err != nil {
				h.t.Fatalf("idle write: %v", err)
			}
			started = time.Now()
		}
		stamp, err := h.sampler.Stamp(ctx, started)
		if err != nil {
			h.t.Fatalf("idle stamp: %v", err)
		}
		stamped := time.Now()
		waited, err := watcher.WaitFor(ctx, stamp, stampAge+10*time.Second)
		if err != nil {
			waited = stampAge + 10*time.Second
		}
		waits = append(waits, idleWait{afterWrite: afterWrite, stamp: stamped.Sub(started), gate: waited})
	}
	return waits
}

func millis(d time.Duration) string {
	return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 2, 64)
}

func percentile(sorted []time.Duration, fraction float64) time.Duration {
	return sorted[min(int(float64(len(sorted))*fraction), len(sorted)-1)]
}

func resultHeader() []string {
	return []string{
		"source", "scenario", "write_rate_target", "write_rate_achieved",
		"reads", "matched", "dropped_at_gate", "first_pass_failed", "candidates", "first_pass_mismatch_rate",
		"confirmed", "not_reproduced", "unresolved", "planted_reads", "planted_confirmed",
		"recheck_rounds", "recheck_primary_ms", "recheck_primary_ms_per_candidate",
		"client_primary_ms", "sampler_ms", "progress_poll_ms", "progress_charged_to_primary",
		"stamp_wait_p50_ms", "stamp_wait_p99_ms", "gate_wait_p50_ms", "gate_wait_p99_ms", "gate_wait_max_ms", "seconds",
	}
}

func (h *harness) resultRow(source string, scenario scenario, result *tally) []string {
	result.mu.Lock()
	defer result.mu.Unlock()
	costs := result.costs
	perCandidate := time.Duration(0)
	if result.candidates > 0 {
		perCandidate = result.recheckPrimary / time.Duration(result.candidates)
	}
	mismatchRate := 0.0
	if compared := result.matched + result.candidates; compared > 0 {
		mismatchRate = float64(result.candidates) / float64(compared)
	}
	seconds := costs.elapsed.Seconds()
	return []string{
		source, scenario.name, strconv.Itoa(scenario.writeRate),
		strconv.FormatFloat(float64(costs.writes)/seconds, 'f', 0, 64),
		strconv.Itoa(result.reads), strconv.Itoa(result.matched), strconv.Itoa(result.droppedAtGate),
		strconv.Itoa(result.firstPassFailed), strconv.Itoa(result.candidates),
		strconv.FormatFloat(mismatchRate, 'f', 4, 64),
		strconv.Itoa(result.confirmed()), strconv.Itoa(result.classCounts[outcome.NotReproduced]),
		strconv.Itoa(result.classCounts[outcome.Unresolved]),
		strconv.Itoa(result.plantedReads), strconv.Itoa(result.plantedConfirmed),
		strconv.Itoa(result.rounds), millis(result.recheckPrimary), millis(perCandidate),
		millis(result.clientPrimary + costs.writeTime), millis(costs.samplerTime), millis(costs.progressTime),
		strconv.FormatBool(costs.chargesPrimary),
		millis(percentile(result.stampWaits, 0.5)), millis(percentile(result.stampWaits, 0.99)),
		millis(percentile(result.gateWaits, 0.5)), millis(percentile(result.gateWaits, 0.99)),
		millis(result.gateWaits[len(result.gateWaits)-1]),
		strconv.FormatFloat(seconds, 'f', 1, 64),
	}
}

func (h *harness) writeCSV(name string, header []string, rows [][]string) {
	directory := os.Getenv("UNDERSTUDY_M0_DATA_DIR")
	if directory == "" {
		return
	}
	if err := os.MkdirAll(directory, 0o755); err != nil {
		h.t.Fatal(err)
	}
	path := filepath.Join(directory, fmt.Sprintf("%s-pg%s-to-pg%s.csv", name, h.cluster.PrimaryVersion, h.cluster.ShadowVersion))
	file, err := os.Create(path)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	writer := csv.NewWriter(file)
	_ = writer.Write(header)
	_ = writer.WriteAll(rows)
	if err := writer.Error(); err != nil {
		h.t.Fatal(err)
	}
	h.t.Logf("wrote %s", path)
}

// TestPlantedFailuresAcceptQueryFailures checks that a planted read whose
// recheck query failed counts as rare and acceptable, whichever primary read
// failed, while one that saw its data change fails the harness. CI once
// failed on a confirming reread's statement timeout.
func TestPlantedFailuresAcceptQueryFailures(t *testing.T) {
	cases := []struct {
		reason     string
		shouldPass bool
	}{
		{"primary recheck failed with 57014", true},
		{"primary confirming reread failed with 57014", true},
		{"primary second confirming reread failed with 57014", true},
		{"shadow recheck failed with 57014", true},
		{"stamp failed: context deadline exceeded", true},
		{"data kept changing", false},
	}
	for _, testCase := range cases {
		result := &tally{
			plantedReads:      538,
			plantedConfirmed:  537,
			plantedUnresolved: map[string]int{testCase.reason: 1},
		}
		failures := plantedFailures(result)
		if isPassing := len(failures) == 0; isPassing != testCase.shouldPass {
			t.Errorf("%q: failures %v, want passing %v", testCase.reason, failures, testCase.shouldPass)
		}
	}
}
