//go:build integration

package preflight

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/pgtest"
	"github.com/hrbn/understudy/internal/sqlconn"
)

type recordingBreaker struct {
	mutex      sync.Mutex
	forceTrips []string
	releases   []string
}

func (b *recordingBreaker) Attempt(bool) {}

func (b *recordingBreaker) ForceTrip(reason string) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.forceTrips = append(b.forceTrips, reason)
}

func (b *recordingBreaker) Release(reason string) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.releases = append(b.releases, reason)
}

func (b *recordingBreaker) counts() (forceTrips, releases int) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return len(b.forceTrips), len(b.releases)
}

type recordingHealth struct {
	mutex                sync.Mutex
	warnings             []string
	hasSubscriptionError bool
}

func (h *recordingHealth) SetSubscriptionError(isFailing bool) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.hasSubscriptionError = isFailing
}

func (h *recordingHealth) AddWarning(text string) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.warnings = append(h.warnings, text)
}

func (h *recordingHealth) subscriptionError() bool {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return h.hasSubscriptionError
}

type preflightHarness struct {
	preflight *Preflight
	breaker   *recordingBreaker
	health    *recordingHealth
}

func newPreflight(t *testing.T, cluster *pgtest.Cluster) *preflightHarness {
	t.Helper()
	primary := sqlconn.New(cluster.PrimaryDSN(t, pgtest.RoleCatalog))
	shadowCatalog := sqlconn.New(cluster.ShadowDSN(t, pgtest.RoleCatalog))
	t.Cleanup(func() {
		_ = primary.Close(context.Background())
		_ = shadowCatalog.Close(context.Background())
	})
	harness := &preflightHarness{breaker: &recordingBreaker{}, health: &recordingHealth{}}
	harness.preflight = New(Config{
		Publication:      pgtest.Publication,
		Subscription:     pgtest.Subscription,
		RecheckDSN:       cluster.PrimaryDSN(t, pgtest.RoleRecheck),
		ShadowDSN:        cluster.ShadowDSN(t, pgtest.RoleShadow),
		SubscriptionPoll: time.Second,
		QueryTimeout:     2 * time.Second,
	}, primary, shadowCatalog, nil, harness.breaker, harness.health, model.RealClock{},
		slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	return harness
}

func statusByName(checks []Check) map[string]Check {
	byName := map[string]Check{}
	for _, check := range checks {
		byName[check.Name] = check
	}
	return byName
}

// waitFor polls condition every 500 ms until it holds or timeout passes.
func waitFor(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, description)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// The subtests share one cluster and run in order: each leaves the cluster
// as it found it, except the last, which leaves an apply error behind.
func TestPreflight(t *testing.T) {
	cluster := pgtest.Start(t, pgtest.Options{PrimarySchema: "test/integration/testdata/m0.sql"})
	t.Logf("primary %s, shadow %s", cluster.PrimaryVersion, cluster.ShadowVersion)

	t.Run("healthy cluster", func(t *testing.T) {
		harness := newPreflight(t, cluster)
		checks := statusByName(harness.preflight.CheckPrimary(t.Context()))
		expected := map[string]Status{
			"wal_level": Pass, "publication": Pass, "replica identity": Pass,
			"max_slot_wal_keep_size": Warn, "synchronous_standby_names": Pass, "recheck role": Pass,
		}
		for name, status := range expected {
			if checks[name].Status != status {
				t.Errorf("%s: got %s (%s), want %s", name, checks[name].Status, checks[name].Message, status)
			}
		}
		if !strings.Contains(checks["recheck role"].Message, "42501") {
			t.Errorf("recheck role: the INSERT test didn't run: %s", checks["recheck role"].Message)
		}
		if err := harness.preflight.Run(t.Context()); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if len(harness.health.warnings) != 1 || !strings.HasPrefix(harness.health.warnings[0], "max_slot_wal_keep_size") {
			t.Errorf("warnings: %q", harness.health.warnings)
		}
		if forceTrips, _ := harness.breaker.counts(); forceTrips != 0 {
			t.Errorf("a ready shadow tripped the breaker: %q", harness.breaker.forceTrips)
		}
	})

	t.Run("table without a replica identity stops startup", func(t *testing.T) {
		cluster.ExecPrimary(t, "CREATE TABLE no_key (value int)")
		harness := newPreflight(t, cluster)
		err := harness.preflight.Run(t.Context())
		defer cluster.ExecPrimary(t, "DROP TABLE no_key")
		if !errors.Is(err, ErrPrimaryCheckFailed) || !strings.Contains(err.Error(), "public.no_key") {
			t.Fatalf("Run: got %v, want a replica identity failure naming public.no_key", err)
		}
		cluster.ExecPrimary(t, "ALTER TABLE no_key REPLICA IDENTITY FULL")
		if err := harness.preflight.Run(t.Context()); err != nil {
			t.Fatalf("Run after REPLICA IDENTITY FULL: %v", err)
		}
	})

	t.Run("recheck role that can write stops startup", func(t *testing.T) {
		for _, grant := range []string{
			"GRANT INSERT ON ledger TO understudy_recheck",
			"GRANT UPDATE (amount) ON ledger TO understudy_recheck",
			"GRANT pg_write_all_data TO understudy_recheck",
		} {
			cluster.ExecPrimary(t, grant)
			harness := newPreflight(t, cluster)
			err := harness.preflight.Run(t.Context())
			cluster.ExecPrimary(t, strings.Replace(strings.Replace(grant, "GRANT", "REVOKE", 1), " TO ", " FROM ", 1))
			if !errors.Is(err, ErrPrimaryCheckFailed) || !strings.Contains(err.Error(), "recheck role") {
				t.Errorf("%s: Run got %v, want a recheck role failure", grant, err)
			}
		}
		if err := newPreflight(t, cluster).preflight.Run(t.Context()); err != nil {
			t.Fatalf("Run after the grants were revoked: %v", err)
		}
	})

	t.Run("unreachable shadow holds the breaker", func(t *testing.T) {
		harness := newPreflight(t, cluster)
		cluster.PauseShadow(t)
		isPaused := true
		t.Cleanup(func() {
			if isPaused {
				cluster.UnpauseShadow(t)
			}
		})
		if err := harness.preflight.Run(t.Context()); err != nil {
			t.Fatalf("Run: an unreachable shadow stopped startup: %v", err)
		}
		forceTrips, releases := harness.breaker.counts()
		if forceTrips != 1 || releases != 0 || !strings.Contains(harness.breaker.forceTrips[0], "unreachable") {
			t.Fatalf("after Run: force trips %q, releases %d", harness.breaker.forceTrips, releases)
		}
		harness.preflight.pollSubscription(t.Context())
		if forceTrips, _ := harness.breaker.counts(); forceTrips != 1 {
			t.Errorf("a second failed poll tripped again: %q", harness.breaker.forceTrips)
		}
		cluster.UnpauseShadow(t)
		isPaused = false
		waitFor(t, 30*time.Second, "the breaker release", func() bool {
			harness.preflight.pollSubscription(t.Context())
			_, releases := harness.breaker.counts()
			return releases == 1
		})
	})

	t.Run("table still syncing holds the breaker until it is ready", func(t *testing.T) {
		const table = "CREATE TABLE late_sync (id int PRIMARY KEY)"
		cluster.ExecPrimary(t, table)
		// The step an operator runs again after adding a table: the
		// replication role needs SELECT to copy it.
		cluster.ExecPrimary(t, "GRANT SELECT ON late_sync TO "+pgtest.RoleRepl)
		cluster.ExecShadow(t, table)
		// The shadow already has the row, so the table's initial copy fails
		// with a unique violation and the table stays out of state r.
		cluster.ExecShadow(t, "INSERT INTO late_sync VALUES (1)")
		cluster.ExecPrimary(t, "INSERT INTO late_sync VALUES (1)")
		harness := newPreflight(t, cluster)
		harness.preflight.pollSubscription(t.Context())
		if forceTrips, _ := harness.breaker.counts(); forceTrips != 0 {
			t.Fatalf("tripped before the refresh: %q", harness.breaker.forceTrips)
		}
		cluster.ExecShadow(t, "ALTER SUBSCRIPTION "+pgtest.Subscription+" REFRESH PUBLICATION")

		err := harness.preflight.ShadowReady(t.Context())
		if err == nil || !strings.Contains(err.Error(), "state r") {
			t.Fatalf("ShadowReady while syncing: got %v", err)
		}
		harness.preflight.pollSubscription(t.Context())
		if forceTrips, _ := harness.breaker.counts(); forceTrips != 1 {
			t.Fatalf("force trips while syncing: %q", harness.breaker.forceTrips)
		}

		cluster.ExecShadow(t, "DELETE FROM late_sync")
		cluster.WaitForSync(t, time.Minute)
		harness.preflight.pollSubscription(t.Context())
		if forceTrips, releases := harness.breaker.counts(); forceTrips != 1 || releases != 1 {
			t.Fatalf("after the sync: force trips %q, releases %q", harness.breaker.forceTrips, harness.breaker.releases)
		}
	})

	t.Run("apply error sets subscription_error", func(t *testing.T) {
		cluster.WaitForSync(t, time.Minute)
		applyErrors := func() string {
			return cluster.QueryShadowValue(t, "SELECT apply_error_count FROM pg_stat_subscription_stats WHERE subname = '"+pgtest.Subscription+"'")
		}
		baseline := applyErrors()
		harness := newPreflight(t, cluster)
		for range 3 {
			harness.preflight.pollSubscription(t.Context())
			if harness.health.subscriptionError() {
				t.Fatalf("subscription_error set before any apply error (apply_error_count %s)", baseline)
			}
			time.Sleep(time.Second)
		}
		// The same key on both sides: applying the primary's insert fails
		// with a unique violation.
		cluster.ExecShadow(t, "INSERT INTO ledger (id, account_id, amount) VALUES (900001, 1, 1)")
		cluster.ExecPrimary(t, "INSERT INTO ledger (id, account_id, amount) VALUES (900001, 1, 1)")
		waitFor(t, time.Minute, "an apply error", func() bool { return applyErrors() != baseline })
		harness.preflight.pollSubscription(t.Context())
		if !harness.health.subscriptionError() {
			t.Fatalf("apply_error_count went from %s to %s, but subscription_error isn't set", baseline, applyErrors())
		}
		cluster.ExecShadow(t, "DELETE FROM ledger WHERE id = 900001")
	})
}
