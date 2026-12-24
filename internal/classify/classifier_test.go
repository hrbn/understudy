package classify

import (
	"bytes"
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
)

// fixtureGroups are the closed set of fixture folders (item 41).
var fixtureGroups = []string{"unsafe", "eligible", "dependencies", "nondeterministic"}

// classifierReasons are the reasons the classifier decides or counts for a
// session stub. Each needs a fixture.
var classifierReasons = []outcome.Reason{
	outcome.NotSelect, outcome.LockingRead, outcome.SelectInto, outcome.Cursor, outcome.VolatileFunction,
	outcome.DeniedFunction, outcome.TimeLiteral, outcome.RelationNotPublished, outcome.RowSecurity,
	outcome.MaterializedView, outcome.UnloggedOrTemp, outcome.SystemCatalog, outcome.SystemColumn,
	outcome.DeniedView, outcome.OpaqueFunction, outcome.OtherDatabase, outcome.PartialPublication,
	outcome.DependencyLimit, outcome.NondeterministicAggregate, outcome.FloatAggregate, outcome.DistinctOn,
	outcome.Tablesample, outcome.WindowFunction, outcome.LimitNotUnique, outcome.SessionTainted,
	outcome.AfterWrite, outcome.Isolation, outcome.FailedTransaction, outcome.BinaryCustomType,
	outcome.Unparseable, outcome.SplitMismatch, outcome.Copy, outcome.EmptyQuery, outcome.CatalogNotLoaded,
	outcome.NoRowDescription, outcome.PrimaryFailed, outcome.LargeMessage, outcome.TooLarge,
}

// fixture is one testdata SQL file.
type fixture struct {
	path    string
	expect  string
	session map[string]string
	record  map[string]string
	sql     string
}

func readFixture(t *testing.T, path string) fixture {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	parsed := fixture{path: path, session: map[string]string{}, record: map[string]string{}}
	lines := strings.Split(string(content), "\n")
	body := 0
	for ; body < len(lines); body++ {
		header, isHeader := strings.CutPrefix(lines[body], "-- ")
		if !isHeader {
			break
		}
		key, value, _ := strings.Cut(header, ": ")
		name, setting, _ := strings.Cut(value, "=")
		switch key {
		case "expect":
			parsed.expect = value
		case "session":
			parsed.session[name] = setting
		case "record":
			parsed.record[name] = setting
		default:
			t.Fatalf("%s: unknown header %q", path, lines[body])
		}
	}
	parsed.sql = strings.TrimSuffix(strings.Join(lines[body:], "\n"), "\n")
	if parsed.expect == "" {
		t.Fatalf("%s: no expect header", path)
	}
	return parsed
}

// builtinColumnTypes are the type names fixtures use for result columns.
var builtinColumnTypes = map[string]uint32{
	"int4": 23, "int8": 20, "text": 25, "numeric": 1700, "float4": catalog.Float4OID, "float8": catalog.Float8OID,
}

func columnType(t *testing.T, snapshot *catalog.Snapshot, name string) uint32 {
	t.Helper()
	if oid, found := builtinColumnTypes[name]; found {
		return oid
	}
	oid, found := snapshot.TypeOID(name)
	if !found {
		t.Fatalf("unknown column type %q", name)
	}
	return oid
}

// apply sets up the session and builds the fixture's records, then returns
// the decisions for its statements.
func (f fixture) apply(t *testing.T, snapshot *catalog.Snapshot) []decisionEvent {
	h := newHarness(t, snapshot)
	if f.session["catalog"] == "none" {
		h.setSnapshot(nil)
	}
	for name, value := range f.session {
		switch name {
		case "database", "user":
			h.startup.Parameters = slices.DeleteFunc(h.startup.Parameters, func(setting model.Setting) bool { return setting.Name == name })
			h.startup.Parameters = append(h.startup.Parameters, model.Setting{Name: name, Value: value})
		}
	}
	state := h.state()
	for name, value := range f.session {
		switch name {
		case "tainted":
			state.isTainted = true
		case "isolation":
			state.hasUnit, state.unitID, state.unitIsolation = true, h.unitID, value
		case "unit":
			state.hasUnit, state.unitID, state.isUnitDirty = true, h.unitID, true
		case "catalog", "database", "user":
		default:
			state.trackedSettings[name] = value
		}
	}

	edit := func(record *model.StatementRecord) {
		for name, value := range f.record {
			switch name {
			case "sqlstate":
				record.SQLSTATE = model.SQLSTATE(value)
			case "row_description":
				record.Columns = nil
			case "status":
				record.StatusBefore = value[0]
			case "row_limit":
				limit, _ := strconv.Atoi(value)
				record.RowLimit = int32(limit)
			case "suspended":
				record.IsPortalSuspended = true
			case "stub":
				var reason outcome.Reason
				if err := json.Unmarshal([]byte(strconv.Quote(value)), &reason); err != nil {
					t.Fatal(err)
				}
				record.Reason = reason
			case "tag":
				record.CommandTag = value
			case "param":
				record.Params = [][]byte{[]byte(value)}
			case "columns":
				record.Columns = nil
				for _, typeName := range strings.Split(value, ",") {
					record.Columns = append(record.Columns, model.Column{Name: "column", TypeOID: columnType(t, snapshot, typeName)})
				}
			case "format", "type", "results", "statement_count":
			default:
				t.Fatalf("%s: unknown record header %q", f.path, name)
			}
		}
		if f.record["format"] == "binary" {
			typeOID := columnType(t, snapshot, f.record["type"])
			record.Columns = []model.Column{{Name: "column", TypeOID: typeOID, Format: 1}}
			record.ResultFormats = []int16{1}
		}
	}

	results, _ := strconv.Atoi(f.record["results"])
	if results == 0 {
		record := h.statement(f.sql)
		edit(&record)
		return []decisionEvent{h.runRecord(record)}
	}
	count := results
	if value := f.record["statement_count"]; value != "" {
		count, _ = strconv.Atoi(value)
	}
	before := len(h.decisions.list())
	for i := range results {
		record := h.statement(f.sql)
		record.QueryIndex = i
		record.CommandTag = commandTag(strings.Split(f.sql, ";")[i])
		if i == results-1 {
			edit(&record)
		}
		h.send(record)
	}
	h.sequence++
	h.send(model.StatementRecord{Kind: model.RecordQueryEnd, SessionID: 1, Sequence: h.sequence, UnitID: h.unitID, StatementCount: count})
	return h.decisions.list()[before:]
}

func fixturePaths(t *testing.T) []string {
	t.Helper()
	var paths []string
	for _, group := range fixtureGroups {
		matches, err := filepath.Glob(filepath.Join("testdata", group, "*.sql"))
		if err != nil {
			t.Fatal(err)
		}
		paths = append(paths, matches...)
	}
	if len(paths) == 0 {
		t.Fatal("no fixtures")
	}
	return paths
}

func TestFixtures(t *testing.T) {
	snapshot := loadFixtureCatalog(t)
	for _, path := range fixturePaths(t) {
		t.Run(strings.TrimSuffix(strings.TrimPrefix(path, "testdata/"), ".sql"), func(t *testing.T) {
			parsed := readFixture(t, path)
			events := parsed.apply(t, snapshot)
			if len(events) == 0 {
				t.Fatal("no decisions")
			}
			last := events[len(events)-1]
			if last.name() != parsed.expect {
				t.Errorf("decision = %s, want %s\n%s", last.name(), parsed.expect, parsed.sql)
			}
			if parsed.expect == "shadowed" {
				return
			}
			for _, event := range events {
				if event.job != nil {
					t.Errorf("a statement was shadowed in a fixture that expects %s", parsed.expect)
				}
			}
		})
	}
}

var fixtureName = regexp.MustCompile(`^([a-z_]+?)(-[0-9]+)?\.sql$`)

// TestFixtureNames checks that the fixture set is closed and covers every
// reason the classifier decides.
func TestFixtureNames(t *testing.T) {
	entries, err := os.ReadDir("testdata")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		switch {
		case entry.Name() == "catalog.json":
		case entry.IsDir() && slices.Contains(fixtureGroups, entry.Name()):
		default:
			t.Errorf("testdata/%s isn't a fixture group", entry.Name())
		}
	}
	covered := map[string]bool{}
	err = filepath.WalkDir("testdata", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || path == filepath.Join("testdata", "catalog.json") {
			return err
		}
		match := fixtureName.FindStringSubmatch(entry.Name())
		if match == nil || filepath.Dir(filepath.Dir(path)) != "testdata" {
			t.Errorf("%s: fixture names are <reason>[-<n>].sql in a group folder", path)
			return nil
		}
		name := match[1]
		if name == "shadowed" {
			if match[2] == "" {
				t.Errorf("%s: shadowed fixtures are numbered", path)
			}
			return nil
		}
		var reason outcome.Reason
		if err := json.Unmarshal([]byte(strconv.Quote(name)), &reason); err != nil {
			t.Errorf("%s: %q isn't a reason", path, name)
			return nil
		}
		if readFixture(t, path).expect != name {
			t.Errorf("%s: expect header doesn't match the file name", path)
		}
		covered[name] = true
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, reason := range classifierReasons {
		if !covered[reason.String()] {
			t.Errorf("no fixture for %s", reason)
		}
	}
}

// TestDroppedRecords covers the dropped-record rules: inside a block, a
// dropped write makes the unit's earlier reads own_write and later reads
// after_write, and taints the session; a dropped autocommit SET also taints it.
func TestDroppedRecords(t *testing.T) {
	t.Run("write in a block", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("BEGIN")
		h.status = 'T'
		h.runHeld("SELECT id FROM accounts")
		h.skipRecord()
		h.expect(h.run("SELECT id FROM accounts"), "after_write")
		// The dropped record could have written any table, so the held
		// read isn't shadowed.
		if names := eventNames(h.endBlock("COMMIT")); !slices.Equal(names, []string{"own_write"}) {
			t.Errorf("COMMIT released %v", names)
		}
		h.newUnit('I')
		h.expect(h.run("SELECT id FROM accounts"), "session_tainted")
	})
	t.Run("autocommit set", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.expect(h.run("SELECT id FROM accounts"), "shadowed")
		h.newUnit('I')
		h.skipRecord()
		h.newUnit('I')
		h.expect(h.run("SELECT id FROM accounts"), "session_tainted")
	})
	t.Run("end of a simple query", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		for i := range 2 {
			record := h.statement("SELECT 1 FROM accounts; SELECT 2 FROM accounts")
			record.QueryIndex = i
			h.send(record)
		}
		h.skipRecord()
		h.newUnit('I')
		h.send(h.statement("SELECT id FROM accounts"))
		if got := h.decisions.names(); !slices.Equal(got, []string{"split_mismatch", "split_mismatch", "session_tainted"}) {
			t.Errorf("decisions = %v", got)
		}
	})
}

func TestStubs(t *testing.T) {
	t.Run("too_large SET taints", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		record := h.statement("")
		record.Reason, record.CommandTag = outcome.TooLarge, "SET"
		h.expect(h.runRecord(record), "too_large")
		h.newUnit('I')
		h.expect(h.run("SELECT id FROM accounts"), "session_tainted")
	})
	t.Run("large_message write dirties the unit", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("BEGIN")
		h.status = 'T'
		record := h.statement("")
		record.Reason, record.CommandTag = outcome.LargeMessage, "INSERT 0 1"
		h.expect(h.runRecord(record), "large_message")
		h.expect(h.run("SELECT id FROM accounts"), "after_write")
		h.run("COMMIT")
		h.newUnit('I')
		h.expect(h.run("SELECT id FROM accounts"), "shadowed")
	})
	t.Run("large_message SELECT keeps the unit clean", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		record := h.statement("")
		record.Reason, record.CommandTag = outcome.LargeMessage, "SELECT 1"
		h.expect(h.runRecord(record), "large_message")
		h.expect(h.run("SELECT id FROM accounts"), "shadowed")
	})
}

// TestRuleCacheFollowsSnapshot checks that a refreshed catalog with a new
// snapshot ID isn't answered from the rule cache.
func TestRuleCacheFollowsSnapshot(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	h.expect(h.run("SELECT id FROM accounts"), "shadowed")

	content, err := os.ReadFile(filepath.Join("testdata", "catalog.json"))
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(content, &document); err != nil {
		t.Fatal(err)
	}
	for _, relation := range document["relations"].([]any) {
		if entry := relation.(map[string]any); entry["name"] == "public.accounts" {
			entry["published"] = ""
		}
	}
	unpublished, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	refreshed, err := catalog.FromJSON(bytes.NewReader(unpublished))
	if err != nil {
		t.Fatal(err)
	}
	refreshed.ID = h.currentSnapshot().ID + 1
	h.setSnapshot(refreshed)
	h.newUnit('I')
	h.expect(h.run("SELECT id FROM accounts"), "relation_not_published")
}

func TestJob(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	h.reported = []model.Setting{{Name: "TimeZone", Value: "Europe/Berlin"}, {Name: "application_name", Value: "billing"}}
	record := h.statement("SELECT id FROM accounts WHERE id = $1")
	record.Params, record.ParamOIDs = [][]byte{[]byte("7")}, []uint32{23}
	record.Digest = model.Digest{RowCount: 1}
	record.PrimaryDuration = 3 * time.Millisecond
	event := h.runRecord(record)
	if event.job == nil {
		t.Fatalf("decision = %s, want a job", event.name())
	}
	job := event.job
	if job.Query.SQL != record.SQL || string(job.Query.Params[0]) != "7" || job.Query.ParamOIDs[0] != 23 {
		t.Errorf("query = %+v", job.Query)
	}
	if job.Query.Shape == "" {
		t.Error("job has no shape")
	}
	if job.P0.Digest.RowCount != 1 || job.P0.Duration != 3*time.Millisecond || len(job.P0.Digest.Columns) == 0 {
		t.Errorf("P0 = %+v", job.P0)
	}
	want := []model.Setting{{Name: "search_path", Value: `"app", public`}, {Name: "TimeZone", Value: "Europe/Berlin"}, {Name: "DateStyle", Value: "ISO, MDY"}}
	if !slices.Equal(job.Query.Settings, want) {
		t.Errorf("settings = %v, want %v", job.Query.Settings, want)
	}
}

func TestShapesAreDescribedOnceWithMaskedSQL(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	first := h.runRecord(h.statement("SELECT id FROM accounts WHERE id = 7"))
	second := h.runRecord(h.statement("SELECT id FROM accounts WHERE id = 8"))
	if first.job == nil || second.job == nil {
		t.Fatalf("decisions %s and %s, want two jobs", first.name(), second.name())
	}
	shape := first.job.Query.Shape
	if second.job.Query.Shape != shape {
		t.Fatal("the two statements got different shapes")
	}
	described := h.decisions.described(shape)
	if len(described) != 1 {
		t.Fatalf("shape described %d times, want once: %q", len(described), described)
	}
	if strings.Contains(described[0], "7") || !strings.Contains(described[0], "$1") {
		t.Errorf("described SQL = %q, want the literal masked as $1", described[0])
	}
}

// The report shows a shape's SQL even with values masked, so a comment's
// contents mustn't reach it.
func TestDescribedSQLHasNoComments(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	decision := h.runRecord(h.statement("SELECT id FROM accounts /* user: alice@example.com */ WHERE id = 7 -- req 1234"))
	if decision.job == nil {
		t.Fatalf("decision %s, want a job", decision.name())
	}
	described := h.decisions.described(decision.job.Query.Shape)
	if len(described) != 1 || strings.Contains(described[0], "alice") || strings.Contains(described[0], "1234") {
		t.Errorf("described SQL = %q, want it without the comments", described)
	}
}

func TestSimpleQueryJobsUseTheirStatement(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	events := h.runQuery("SELECT id FROM accounts; SELECT 2 FROM ledger_entries", 2)
	if len(events) != 2 || events[0].job == nil || events[1].job == nil {
		t.Fatalf("decisions = %v", h.decisions.names())
	}
	if events[0].job.Query.SQL != "SELECT id FROM accounts" || events[1].job.Query.SQL != "SELECT 2 FROM ledger_entries" {
		t.Errorf("SQL = %q, %q", events[0].job.Query.SQL, events[1].job.Query.SQL)
	}
	if events[0].job.Query.Shape == events[1].job.Query.Shape {
		t.Error("different statements share a shape")
	}
}

func TestSplitMismatchOnFailure(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	// The second statement failed, so the third never ran: two results for
	// three statements is consistent.
	record := h.statement("SELECT 1 FROM accounts; SELECT x FROM accounts; SELECT 3 FROM accounts")
	record.QueryIndex = 0
	h.send(record)
	record = h.statement(record.SQL)
	record.QueryIndex, record.SQLSTATE = 1, "22012"
	h.send(record)
	h.sequence++
	h.send(model.StatementRecord{Kind: model.RecordQueryEnd, SessionID: 1, Sequence: h.sequence, StatementCount: 2, UnitID: h.unitID})
	if got := h.decisions.names(); !slices.Equal(got, []string{"shadowed", "shadowed"}) {
		t.Errorf("decisions = %v", got)
	}
}

func TestFunctionCallMessage(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	record := h.statement("")
	record.IsFunctionCall = true
	h.expect(h.runRecord(record), "not_select")
	h.expect(h.run("SELECT id FROM accounts"), "after_write")
}

// TestSendAndStop covers the channel, the in-flight bound and draining.
func TestSendAndStop(t *testing.T) {
	t.Run("in-flight bound", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		config := testConfig()
		config.MaxInflightBytes = int64(2 * (recordOverhead + len("SELECT 1")))
		classifier := New(config, h.currentSnapshot, h.decisions, h.decisions, nil, nil)
		if !classifier.Send(h.statement("SELECT 1")) || !classifier.Send(h.statement("SELECT 2")) {
			t.Fatal("first two records were refused")
		}
		if classifier.Send(h.statement("SELECT 3")) {
			t.Error("a record past the in-flight bound was accepted")
		}
	})
	t.Run("full channel", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		config := testConfig()
		config.WorkerChannel = 1
		classifier := New(config, h.currentSnapshot, h.decisions, h.decisions, nil, nil)
		if !classifier.Send(h.statement("SELECT 1")) {
			t.Fatal("first record was refused")
		}
		if classifier.Send(h.statement("SELECT 2")) {
			t.Error("a record past a full channel was accepted")
		}
	})
	t.Run("stop handles queued records", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		classifier := New(testConfig(), h.currentSnapshot, h.decisions, h.decisions, h.classifier.clock, h.classifier.logger)
		for range 3 {
			classifier.Send(h.statement("SELECT id FROM accounts"))
		}
		classifier.Start()
		if err := classifier.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := h.decisions.names(); !slices.Equal(got, []string{"shadowed", "shadowed", "shadowed"}) {
			t.Errorf("decisions = %v", got)
		}
		classifier.Send(h.statement("SELECT id FROM accounts"))
		if got := h.decisions.list(); len(got) != 4 || got[3].reason != outcome.Drain {
			t.Errorf("a send after stop gave %v, want drain", h.decisions.names())
		}
		if classifier.inflight.Load() != 0 {
			t.Errorf("in-flight bytes = %d after stop", classifier.inflight.Load())
		}
	})
	t.Run("abandoned stop drops with drain", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		classifier := New(testConfig(), h.currentSnapshot, h.decisions, h.decisions, h.classifier.clock, h.classifier.logger)
		for i := range 2 {
			record := h.statement("SELECT 1 FROM accounts; SELECT 2 FROM accounts")
			record.QueryIndex = i
			classifier.Send(record)
		}
		classifier.Start()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := classifier.Stop(ctx); err != nil {
			t.Fatal(err)
		}
		events := h.decisions.list()
		if len(events) != 2 {
			t.Fatalf("decisions = %v, want 2", h.decisions.names())
		}
		for _, event := range events {
			if event.reason != outcome.Drain || event.result != outcome.Dropped {
				t.Errorf("decision = %s, want drain", event.name())
			}
		}
	})
	t.Run("session end frees state", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("SELECT id FROM accounts")
		h.sequence++
		h.send(model.StatementRecord{Kind: model.RecordSessionEnd, SessionID: 1, Sequence: h.sequence})
		if len(h.worker.sessions) != 0 {
			t.Error("session state kept after its end")
		}
	})
}
