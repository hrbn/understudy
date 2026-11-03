//go:build integration

package wal

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/pgtest"
)

// pgconnValueQuerier and pgconnInsertReader stand in for the catalog
// connections the proxy adds in milestone 2.
type pgconnValueQuerier struct {
	connection *pgconn.PgConn
}

func (q pgconnValueQuerier) QueryValue(ctx context.Context, sql string, params ...string) (string, bool, error) {
	encoded := make([][]byte, len(params))
	for i, param := range params {
		encoded[i] = []byte(param)
	}
	reader := q.connection.ExecParams(ctx, sql, encoded, nil, nil, nil)
	value, isPresent := "", false
	for reader.NextRow() {
		if raw := reader.Values()[0]; raw != nil {
			value, isPresent = string(raw), true
		}
	}
	_, err := reader.Close()
	return value, isPresent, err
}

type pgconnInsertReader struct {
	querier pgconnValueQuerier
}

func (r pgconnInsertReader) CurrentInsertLSN(ctx context.Context) (model.LSN, error) {
	value, _, err := r.querier.QueryValue(ctx, "SELECT pg_current_wal_insert_lsn()::text")
	if err != nil {
		return 0, err
	}
	return model.ParseLSN(value)
}

// waitForApplied polls the source every 50 ms (gate.progress_poll_interval)
// until it reports stamp or later, and returns how long that took.
func waitForApplied(t *testing.T, source ProgressSource, stamp model.LSN, limit time.Duration) time.Duration {
	t.Helper()
	started := time.Now()
	for {
		applied, err := source.Applied(t.Context())
		if err != nil && !errors.Is(err, ErrNoProgress) {
			t.Fatalf("poll: %v", err)
		}
		if err == nil && applied >= stamp {
			return time.Since(started)
		}
		if time.Since(started) > limit {
			t.Fatalf("source didn't pass stamp %s within %v (last %s, %v)", stamp, limit, applied, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestSubscriptionSourceOnIdlePrimary(t *testing.T) {
	const gateMaxAge = 30 * time.Second
	cluster := pgtest.Start(t, pgtest.Options{PrimarySchema: "test/integration/testdata/m0.sql"})
	shadowVersion, err := strconv.Atoi(cluster.QueryShadowValue(t, "SHOW server_version_num"))
	if err != nil {
		t.Fatal(err)
	}
	source, err := NewSubscriptionSource(
		pgconnValueQuerier{pgtest.Connect(t, cluster.ShadowDSN(t, pgtest.RoleCatalog))},
		pgtest.Subscription, shadowVersion)
	if err != nil {
		t.Fatal(err)
	}
	sampler := NewSampler(
		pgconnInsertReader{pgconnValueQuerier{pgtest.Connect(t, cluster.PrimaryDSN(t, pgtest.RoleCatalog))}},
		model.RealClock{}, &recordingCharger{},
		SamplerConfig{Interval: 100 * time.Millisecond, IdleInterval: 10 * time.Second})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go sampler.Run(ctx)

	// Each attempt lets the primary go quiet, then commits one row and stamps
	// after it. Nothing else writes WAL, so the source passes the stamp only
	// when the walsender sends a keepalive at or past it. It usually pings
	// right after sending the commit; when the subscriber's reply arrives
	// first it doesn't, and the source waits for the next WAL record, such as
	// the background writer's standby snapshot (docs/milestone-0.md).
	// UNDERSTUDY_IDLE_ATTEMPTS sets the number of attempts (default 3).
	attempts := 3
	if text := os.Getenv("UNDERSTUDY_IDLE_ATTEMPTS"); text != "" {
		if attempts, err = strconv.Atoi(text); err != nil || attempts <= 0 {
			t.Fatalf("UNDERSTUDY_IDLE_ATTEMPTS=%q isn't a positive integer", text)
		}
	}
	waits := make([]time.Duration, 0, attempts)
	for range attempts {
		time.Sleep(5 * time.Second)
		cluster.ExecPrimary(t, "INSERT INTO queue (status, payload) VALUES ('idle', 'idle')")
		stamp, err := sampler.Stamp(ctx, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		waits = append(waits, waitForApplied(t, source, stamp, gateMaxAge))
	}
	writeIdleWaits(t, cluster, waits)
	sorted := slices.Sorted(slices.Values(waits))
	t.Logf("idle stamp waits over %d attempts: median %v, max %v", attempts, sorted[len(sorted)/2], sorted[len(sorted)-1])

	// A disabled subscription has no apply worker row: no progress, and not
	// an error the breaker would count.
	cluster.PauseReplication(t)
	deadline := time.Now().Add(gateMaxAge)
	for {
		_, err := source.Applied(t.Context())
		if errors.Is(err, ErrNoProgress) {
			break
		}
		if err != nil {
			t.Fatalf("disabled subscription: %v, want ErrNoProgress", err)
		}
		if time.Now().After(deadline) {
			t.Fatal("disabled subscription still reports progress")
		}
		time.Sleep(50 * time.Millisecond)
	}

	cluster.ExecPrimary(t, "INSERT INTO queue (status, payload) VALUES ('paused', 'paused')")
	stamp, err := sampler.Stamp(ctx, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	cluster.ResumeReplication(t)
	t.Logf("after resume, stamp %s passed after %v", stamp, waitForApplied(t, source, stamp, gateMaxAge))
}

// writeIdleWaits writes the waits to UNDERSTUDY_M0_DATA_DIR, if set.
func writeIdleWaits(t *testing.T, cluster *pgtest.Cluster, waits []time.Duration) {
	t.Helper()
	directory := os.Getenv("UNDERSTUDY_M0_DATA_DIR")
	if directory == "" {
		return
	}
	if err := os.MkdirAll(directory, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, fmt.Sprintf("idle-distribution-pg%s-to-pg%s.csv", cluster.PrimaryVersion, cluster.ShadowVersion))
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	writer := csv.NewWriter(file)
	_ = writer.Write([]string{"attempt", "gate_wait_ms"})
	for i, wait := range waits {
		_ = writer.Write([]string{strconv.Itoa(i + 1), strconv.FormatFloat(float64(wait)/float64(time.Millisecond), 'f', 2, 64)})
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote %s", path)
}
