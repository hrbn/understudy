package classify

import (
	"os"
	"strings"
	"testing"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"google.golang.org/protobuf/proto"

	"github.com/hrbn/understudy/internal/catalog"
)

// FuzzClassify feeds arbitrary SQL through the parser and the rules
// against the fixture catalog. Nothing may panic, and a shadowed
// statement must have no write, no SELECT INTO, no locking clause, and
// call only functions that resolve to IMMUTABLE or STABLE overloads.
func FuzzClassify(f *testing.F) {
	for _, group := range fixtureGroups {
		entries, err := os.ReadDir("testdata/" + group)
		if err != nil {
			f.Fatal(err)
		}
		for _, entry := range entries {
			content, err := os.ReadFile("testdata/" + group + "/" + entry.Name())
			if err != nil {
				f.Fatal(err)
			}
			var body []string
			for _, line := range strings.Split(string(content), "\n") {
				if !strings.HasPrefix(line, "-- ") {
					body = append(body, line)
				}
			}
			f.Add(strings.Join(body, "\n"))
		}
	}
	snapshot := loadFixtureCatalog(f)
	path := catalog.ParseSearchPath(`"$user", public`, "app")

	f.Fuzz(func(t *testing.T, sql string) {
		h := newHarness(t, snapshot)
		h.send(h.statement(sql))
		for _, event := range h.decisions.list() {
			if event.job != nil {
				checkShadowed(t, snapshot, path, event.job.Query.SQL)
			}
		}
	})
}

func checkShadowed(t *testing.T, snapshot *catalog.Snapshot, path catalog.SearchPath, sql string) {
	t.Helper()
	parsed := parseSQL(sql, false)
	if parsed.isRejected || len(parsed.statements) != 1 {
		t.Fatalf("shadowed SQL doesn't parse to one statement: %q", sql)
	}
	tree := parsed.statements[0].tree
	if containsWrite(tree) {
		t.Fatalf("shadowed a write: %q", sql)
	}
	if tree.GetSelectStmt().GetIntoClause() != nil {
		t.Fatalf("shadowed SELECT INTO: %q", sql)
	}
	walk(tree, visitor{enter: func(message proto.Message) bool {
		switch node := message.(type) {
		case *pg_query.InsertStmt, *pg_query.UpdateStmt, *pg_query.DeleteStmt, *pg_query.MergeStmt:
			t.Fatalf("shadowed a write: %q", sql)
		case *pg_query.LockingClause:
			t.Fatalf("shadowed a locking read: %q", sql)
		case *pg_query.FuncCall:
			schema, name := functionName(node)
			overloads := snapshot.Functions(catalog.Name{Schema: schema, Name: strings.ToLower(name)}, path)
			if len(overloads) == 0 {
				t.Fatalf("shadowed a call to unknown function %s: %q", name, sql)
			}
			for _, overload := range overloads {
				if overload.Volatility == catalog.Volatile {
					t.Fatalf("shadowed a call to volatile %s: %q", name, sql)
				}
			}
		}
		return true
	}, leave: func(proto.Message) {}})
}
