//go:build integration

package pgtest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestClusterReplicatesAndRolesAreReadOnly(t *testing.T) {
	cluster := Start(t, Options{PrimarySchema: "test/integration/testdata/m0.sql"})
	t.Logf("primary %s, shadow %s", cluster.PrimaryVersion, cluster.ShadowVersion)

	cluster.ExecPrimary(t, "INSERT INTO ledger (id, account_id, amount) VALUES (1, 1, 10.5)")
	waitForShadowValue(t, cluster, "SELECT count(*) FROM ledger", "1")

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	recheck := Connect(t, cluster.PrimaryDSN(t, RoleRecheck))
	if _, err := recheck.Exec(ctx, "SELECT amount FROM ledger WHERE id = 1").ReadAll(); err != nil {
		t.Fatalf("recheck role can't read a published table: %v", err)
	}
	expectSQLSTATE(t, recheck, "UPDATE ledger SET amount = 0", "25006")

	shadow := Connect(t, cluster.ShadowDSN(t, RoleShadow))
	if _, err := shadow.Exec(ctx, "SELECT amount FROM ledger WHERE id = 1").ReadAll(); err != nil {
		t.Fatalf("shadow role can't read a subscribed table: %v", err)
	}
	expectSQLSTATE(t, shadow, "DELETE FROM ledger", "25006")

	// The catalog role must see both progress candidates and the insert
	// position without extra grants.
	shadowCatalog := Connect(t, cluster.ShadowDSN(t, RoleCatalog))
	expectNonNull(t, shadowCatalog, "SELECT latest_end_lsn::text FROM pg_stat_subscription WHERE subname = '"+Subscription+"' AND relid IS NULL")
	primaryCatalog := Connect(t, cluster.PrimaryDSN(t, RoleCatalog))
	expectNonNull(t, primaryCatalog, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = '"+Subscription+"'")
	expectNonNull(t, primaryCatalog, "SELECT pg_current_wal_insert_lsn()::text")
}

func waitForShadowValue(t *testing.T, cluster *Cluster, sql, want string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		got := cluster.QueryShadowValue(t, sql)
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s on the shadow = %s, want %s", sql, got, want)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func expectSQLSTATE(t *testing.T, connection *pgconn.PgConn, sql, want string) {
	t.Helper()
	_, err := connection.Exec(context.Background(), sql).ReadAll()
	var serverError *pgconn.PgError
	if !errors.As(err, &serverError) || serverError.Code != want {
		t.Fatalf("%s: error %v, want SQLSTATE %s", sql, err, want)
	}
}

func expectNonNull(t *testing.T, connection *pgconn.PgConn, sql string) {
	t.Helper()
	results, err := connection.Exec(context.Background(), sql).ReadAll()
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	if len(results) == 0 || len(results[0].Rows) == 0 || results[0].Rows[0][0] == nil {
		t.Fatalf("%s returned no value", sql)
	}
	t.Logf("%s = %s", sql, results[0].Rows[0][0])
}
