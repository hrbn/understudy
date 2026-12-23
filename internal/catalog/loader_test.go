package catalog

import (
	"slices"
	"testing"
)

func TestParseTextArray(t *testing.T) {
	cases := []struct {
		input string
		want  []string
	}{
		{`{}`, nil},
		{`{search_path=public,TimeZone=UTC}`, []string{"search_path=public", "TimeZone=UTC"}},
		{`{"search_path=\"$user\", public",DateStyle=ISO}`, []string{`search_path="$user", public`, "DateStyle=ISO"}},
		{`{a,NULL,"NULL"}`, []string{"a", "NULL"}},
		{`{"a,b",c}`, []string{"a,b", "c"}},
	}
	for _, testCase := range cases {
		if got := ParseTextArray(testCase.input); !slices.Equal(got, testCase.want) {
			t.Errorf("ParseTextArray(%q) = %q, want %q", testCase.input, got, testCase.want)
		}
	}
}

func TestNormalizeBody(t *testing.T) {
	cases := map[string]string{
		"BEGIN ATOMIC\n SELECT 1;\n SELECT 2;\nEND": "SELECT 1;\n SELECT 2;",
		"RETURN ($1 + 1)":   "SELECT ($1 + 1)",
		" select x from t ": "select x from t",
	}
	for input, want := range cases {
		if got := NormalizeBody(input); got != want {
			t.Errorf("NormalizeBody(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestSearchPathAndResolution(t *testing.T) {
	path := ParseSearchPath(`"$user", public, "Mixed Case"`, "alice")
	if !slices.Equal(path, SearchPath{"alice", "public", "Mixed Case"}) {
		t.Fatalf("path = %q", path)
	}
	snapshot := NewSnapshot(Parts{
		Relations: []Relation{
			{OID: 1, Schema: "public", Name: "accounts", Kind: Table, Publication: PublishedInFull},
			{OID: 2, Schema: "alice", Name: "accounts", Kind: Table},
			{OID: 3, Schema: "pg_temp_3", Name: "scratch", Kind: Table, Persistence: Temporary},
			{OID: 4, Schema: "public", Name: "scratch", Kind: Table, Publication: PublishedInFull},
		},
		Functions: []Function{
			{OID: 10, Schema: "pg_catalog", Name: "lower", Volatility: Immutable},
			{OID: 11, Schema: "public", Name: "lower", Volatility: Volatile},
		},
	})
	if relation, isFound, _ := snapshot.Relation(Name{Name: "accounts"}, path); !isFound || relation.OID != 2 {
		t.Fatalf("accounts resolved to %+v, want alice.accounts", relation)
	}
	if _, _, isTemporary := snapshot.Relation(Name{Name: "scratch"}, path); !isTemporary {
		t.Fatal("scratch should resolve as possibly temporary")
	}
	if volatility, _ := snapshot.FunctionVolatility(Name{Name: "lower"}, path); volatility != Volatile {
		t.Fatalf("lower volatility = %c, want the most volatile overload", volatility)
	}
	if volatility, _ := snapshot.FunctionVolatility(Name{Schema: "pg_catalog", Name: "lower"}, path); volatility != Immutable {
		t.Fatalf("pg_catalog.lower volatility = %c, want immutable", volatility)
	}
}

func TestTablePublication(t *testing.T) {
	relations := []Relation{
		{OID: 1, Schema: "public", Name: "events", Kind: PartitionedTable, Children: []uint32{2, 3}},
		{OID: 2, Schema: "public", Name: "events_2025", Kind: Table, Publication: PublishedInFull},
		{OID: 3, Schema: "public", Name: "events_2026", Kind: Table},
		{OID: 4, Schema: "public", Name: "items", Kind: Table, Publication: PublishedInFull, Children: []uint32{5}},
		{OID: 5, Schema: "public", Name: "items_archive", Kind: Table, Publication: PublishedInPart},
		{OID: 6, Schema: "public", Name: "logs", Kind: PartitionedTable, Publication: PublishedInFull, Children: []uint32{7}},
		{OID: 7, Schema: "public", Name: "logs_1", Kind: Table},
	}
	leafByLeaf := NewSnapshot(Parts{Relations: relations})
	viaRoot := NewSnapshot(Parts{Relations: relations, Publication: Publication{IsViaRoot: true}})
	cases := []struct {
		snapshot *Snapshot
		oid      uint32
		want     PublicationState
	}{
		{leafByLeaf, 1, NotPublished},
		{leafByLeaf, 2, PublishedInFull},
		{leafByLeaf, 4, PublishedInPart},
		{leafByLeaf, 6, NotPublished},
		{viaRoot, 6, PublishedInFull},
	}
	for _, testCase := range cases {
		relation, _ := testCase.snapshot.RelationByOID(testCase.oid)
		if got := testCase.snapshot.TablePublication(relation); got != testCase.want {
			t.Errorf("%s: publication = %d, want %d", relation.Name, got, testCase.want)
		}
	}
}

func TestSettingDefaultsPrecedence(t *testing.T) {
	snapshot := NewSnapshot(Parts{
		ServerIsolation: "read committed",
		ServerSettings:  []RoleSetting{{Name: "TimeZone", Value: "UTC"}},
		RoleSettings: []RoleSetting{
			{Database: "app", Name: "TimeZone", Value: "Europe/Paris"},
			{Role: "alice", Name: "TimeZone", Value: "Asia/Tokyo"},
			{Role: "alice", Database: "app", Name: "default_transaction_isolation", Value: "repeatable read"},
		},
	})
	if got := snapshot.SettingDefaults("bob", "app", []string{"timezone"})["timezone"]; got != "Europe/Paris" {
		t.Fatalf("bob in app: TimeZone = %q, want the database's", got)
	}
	if got := snapshot.SettingDefaults("alice", "app", []string{"TimeZone"})["TimeZone"]; got != "Asia/Tokyo" {
		t.Fatalf("alice in app: TimeZone = %q, want the role's", got)
	}
	if got := snapshot.DefaultIsolation("alice", "app"); got != "repeatable read" {
		t.Fatalf("alice in app: isolation = %q", got)
	}
	if got := snapshot.DefaultIsolation("bob", "other"); got != "read committed" {
		t.Fatalf("bob in other: isolation = %q", got)
	}
}
