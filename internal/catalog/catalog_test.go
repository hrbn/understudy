//go:build integration

package catalog

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/pgtest"
	"github.com/hrbn/understudy/internal/sqlconn"
)

const testPublication = "catalog_pub"

func loadSnapshot(t *testing.T, dsn string, scope Scope) (*Loader, *Snapshot) {
	t.Helper()
	connection := sqlconn.New(dsn)
	t.Cleanup(func() { _ = connection.Close(context.Background()) })
	loader := NewLoader(connection, LoaderConfig{
		Scope: scope, Side: "test", Publication: testPublication, QueryTimeout: 10 * time.Second,
		Settings: []string{"TimeZone", "search_path"},
	}, model.RealClock{}, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := loader.Load(t.Context()); err != nil {
		t.Fatalf("Load: %v", err)
	}
	return loader, loader.Snapshot()
}

func mustRelation(t *testing.T, snapshot *Snapshot, name string) Relation {
	t.Helper()
	relation, isFound, _ := snapshot.Relation(Name{Schema: "public", Name: name}, nil)
	if !isFound {
		t.Fatalf("relation public.%s not in the snapshot", name)
	}
	return relation
}

func mustFunction(t *testing.T, snapshot *Snapshot, name string) Function {
	t.Helper()
	overloads := snapshot.Functions(Name{Schema: "public", Name: name}, nil)
	if len(overloads) != 1 {
		t.Fatalf("public.%s: %d overloads, want 1", name, len(overloads))
	}
	return overloads[0]
}

// The loader reads a real primary as the catalog role, so the test also
// shows that role can read every catalog the loader needs.
func TestLoaderReadsPrimary(t *testing.T) {
	cluster := pgtest.Start(t, pgtest.Options{PrimarySchema: "test/integration/testdata/catalog.sql"})
	cluster.ExecPrimary(t, "CREATE PUBLICATION "+testPublication+
		" FOR TABLE accounts, secrets, filtered WHERE (kind = 'public'), narrow (id, visible), listed (id, name),"+
		" wide, events, prices WITH (publish_via_partition_root = true)")
	cluster.ExecPrimary(t, "CREATE ROLE reporting")
	cluster.ExecPrimary(t, "ALTER ROLE reporting IN DATABASE "+pgtest.Database+" SET default_transaction_isolation = 'serializable'")
	cluster.ExecPrimary(t, "ALTER ROLE reporting SET TimeZone = 'Asia/Tokyo'")

	loader, snapshot := loadSnapshot(t, cluster.PrimaryDSN(t, pgtest.RoleCatalog), FullScope)
	if snapshot.ServerVersionNum < 150000 || snapshot.Database != pgtest.Database {
		t.Fatalf("version %d, database %q", snapshot.ServerVersionNum, snapshot.Database)
	}

	t.Run("overloaded function volatility", func(t *testing.T) {
		overloads := snapshot.Functions(Name{Name: "score"}, ParseSearchPath("public", "app"))
		var volatilities []string
		for _, overload := range overloads {
			volatilities = append(volatilities, string(overload.Volatility))
		}
		slices.Sort(volatilities)
		if !slices.Equal(volatilities, []string{"i", "v"}) {
			t.Fatalf("score overloads: volatilities %q, want i and v", volatilities)
		}
		if volatility, isFound := snapshot.FunctionVolatility(Name{Name: "score"}, ParseSearchPath("public", "app")); !isFound || volatility != Volatile {
			t.Fatalf("score: most volatile overload %q, want v", volatility)
		}
		if volatility, _ := snapshot.FunctionVolatility(Name{Name: "now"}, nil); volatility != Stable {
			t.Fatalf("pg_catalog.now: %q, want s", volatility)
		}
	})

	t.Run("function bodies", func(t *testing.T) {
		atomic := mustFunction(t, snapshot, "account_count")
		if !atomic.IsQualifiedBody || !strings.Contains(atomic.Body, "public.accounts") || strings.Contains(atomic.Body, "ATOMIC") {
			t.Errorf("BEGIN ATOMIC body: qualified %v, %q", atomic.IsQualifiedBody, atomic.Body)
		}
		returning := mustFunction(t, snapshot, "double_it")
		if !returning.IsQualifiedBody || !strings.HasPrefix(returning.Body, "SELECT") {
			t.Errorf("RETURN body: qualified %v, %q", returning.IsQualifiedBody, returning.Body)
		}
		quoted := snapshot.Functions(Name{Schema: "public", Name: "score"}, nil)
		for _, overload := range quoted {
			if overload.IsQualifiedBody || !strings.HasPrefix(overload.Body, "SELECT") {
				t.Errorf("quoted body: qualified %v, %q", overload.IsQualifiedBody, overload.Body)
			}
		}
		if plpgsql := mustFunction(t, snapshot, "constant_one"); plpgsql.Language != "plpgsql" || plpgsql.Body != "" {
			t.Errorf("plpgsql: language %q, body %q", plpgsql.Language, plpgsql.Body)
		}
	})

	t.Run("view definition", func(t *testing.T) {
		view := mustRelation(t, snapshot, "account_emails")
		if view.Kind != View || !strings.Contains(view.ViewSQL, "public.accounts") {
			t.Fatalf("view: kind %c, SQL %q", view.Kind, view.ViewSQL)
		}
	})

	t.Run("row-level security", func(t *testing.T) {
		if !mustRelation(t, snapshot, "secrets").HasRowSecurity || mustRelation(t, snapshot, "accounts").HasRowSecurity {
			t.Fatal("row-level security flags are wrong")
		}
	})

	t.Run("publication membership", func(t *testing.T) {
		if !snapshot.Publication.IsViaRoot {
			t.Error("publish_via_partition_root not read")
		}
		expected := map[string]PublicationState{
			"accounts": PublishedInFull, "filtered": PublishedInPart, "narrow": PublishedInPart,
			"listed": PublishedInFull, "wide": PublishedInFull, "unpublished": NotPublished,
			"events": PublishedInFull,
		}
		for name, state := range expected {
			if got := snapshot.TablePublication(mustRelation(t, snapshot, name)); got != state {
				t.Errorf("%s: publication state %d, want %d", name, got, state)
			}
		}
	})

	t.Run("unique keys", func(t *testing.T) {
		var keys []string
		for _, key := range snapshot.UniqueNotNullKeys(mustRelation(t, snapshot, "accounts")) {
			keys = append(keys, strings.Join(key, ","))
		}
		slices.Sort(keys)
		if !slices.Equal(keys, []string{"id", "owner,region"}) {
			t.Fatalf("accounts unique keys %q, want id and owner,region", keys)
		}
	})

	t.Run("role settings", func(t *testing.T) {
		if isolation := snapshot.DefaultIsolation("reporting", pgtest.Database); isolation != "serializable" {
			t.Errorf("reporting isolation %q, want serializable", isolation)
		}
		if isolation := snapshot.DefaultIsolation("app", pgtest.Database); isolation != "read committed" {
			t.Errorf("default isolation %q, want read committed", isolation)
		}
		if zone := snapshot.SettingDefaults("reporting", pgtest.Database, []string{"TimeZone"})["TimeZone"]; zone != "Asia/Tokyo" {
			t.Errorf("reporting TimeZone %q, want Asia/Tokyo", zone)
		}
	})

	t.Run("types and columns", func(t *testing.T) {
		typeOID, isFound := snapshot.TypeOID("public.money_amount")
		if !isFound {
			t.Fatal("public.money_amount not found")
		}
		if userType, _ := snapshot.UserType(typeOID); !userType.IsComposite {
			t.Error("money_amount isn't composite")
		}
		if !snapshot.IsCustomCompositeOrArray(typeOID) {
			t.Error("money_amount isn't a custom composite")
		}
		column, isFound, err := loader.ResolveColumn(t.Context(), "public", "prices", "amount")
		if err != nil || !isFound || column.FormattedType != "numeric(18,2)" {
			t.Fatalf("ResolveColumn: %+v, found %v, %v", column, isFound, err)
		}
		const numericOID, typmod18And2 = 1700, (18<<16 | 2) + 4
		if formatted, err := loader.FormatType(t.Context(), numericOID, typmod18And2); err != nil || formatted != "numeric(18,2)" {
			t.Fatalf("FormatType: %q, %v", formatted, err)
		}
	})

	t.Run("shadow types", func(t *testing.T) {
		_, shadowSnapshot := loadSnapshot(t, cluster.ShadowDSN(t, pgtest.RoleCatalog), TypesScope)
		if _, isFound := shadowSnapshot.TypeOID("public.money_amount"); !isFound {
			t.Fatal("the shadow's types scope didn't read public.money_amount")
		}
		if _, isFound, _ := shadowSnapshot.Relation(Name{Schema: "public", Name: "accounts"}, nil); isFound {
			t.Fatal("the types scope read relations")
		}
	})
}
