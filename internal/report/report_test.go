package report

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/results"
	testclock "github.com/hrbn/understudy/internal/testutil"
)

var shouldUpdate = flag.Bool("update", false, "rewrite the golden files")

var (
	runStart = time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)
	runEnd   = runStart.Add(70 * time.Minute)
)

// Postgres type modifiers: numeric(p,s) is ((p << 16) | s) + 4.
const (
	typmodNumeric18x2 = (18<<16 | 2) + 4
	typmodNumeric18x6 = (18<<16 | 6) + 4
	oidInteger        = 23
	oidNumeric        = 1700
	oidText           = 25
)

// fixedTypes answers format_type for the fixture's columns.
type fixedTypes struct{}

func (fixedTypes) FormatType(_ context.Context, typeOID uint32, typmod int32) (string, error) {
	switch {
	case typeOID == oidInteger:
		return "integer", nil
	case typeOID == oidText:
		return "text", nil
	case typeOID == oidNumeric && typmod == typmodNumeric18x2:
		return "numeric(18,2)", nil
	case typeOID == oidNumeric && typmod == typmodNumeric18x6:
		return "numeric(18,6)", nil
	}
	return "", errors.New("no such type")
}

func result(columns []model.Column, rows ...[]string) model.Result {
	converted := make([][][]byte, len(rows))
	for i, row := range rows {
		for _, value := range row {
			if value == "NULL" {
				converted[i] = append(converted[i], nil)
				continue
			}
			converted[i] = append(converted[i], []byte(value))
		}
	}
	return model.Result{Digest: model.Digest{RowCount: int64(len(rows)), Columns: columns}, Rows: converted}
}

const (
	balanceShape = "a1b2c3d4e5f60718"
	amountShape  = "0f1e2d3c4b5a6978"
	cursorShape  = "99aa88bb77cc66dd"
	healthyShape = "1234567890abcdef"
)

// fixtureStore holds a run with a confirmed value mismatch, a column type
// change, a skipped shape and some drops.
func fixtureStore(t *testing.T, secret string) *results.Store {
	t.Helper()
	clock := testclock.NewManualClock(runStart)
	store := results.NewStore(results.Config{
		MaxShapes: 100, ExamplesPerClass: 3, MaxExampleBytes: 1 << 20, WarmupEnds: runStart.Add(10 * time.Minute),
	}, clock, nil)

	// The warm-up: counted apart, outside the verdict.
	store.Seen()
	store.Outcome(healthyShape, outcome.Eligible, outcome.Shadowed, 0)
	store.Class(healthyShape, outcome.Value, &model.Example{})
	clock.Advance(10 * time.Minute)

	store.DescribeShape(balanceShape, "SELECT id, balance FROM accounts WHERE owner = $1")
	store.DescribeShape(amountShape, "SELECT id, amount FROM payments WHERE id = $1")
	store.DescribeShape(cursorShape, "SELECT * FROM audit_log ORDER BY at")
	store.DescribeShape(healthyShape, "SELECT name FROM plans WHERE id = $1")

	record := func(shape string, kind outcome.Kind, result outcome.Outcome, reason outcome.Reason, times int) {
		for range times {
			store.Seen()
			store.Outcome(shape, kind, result, reason)
		}
	}
	record(healthyShape, outcome.Eligible, outcome.Shadowed, 0, 400)
	for range 400 {
		store.Class(healthyShape, outcome.Match, nil)
	}
	record(balanceShape, outcome.Eligible, outcome.Shadowed, 0, 60)
	for range 57 {
		store.Class(balanceShape, outcome.Match, nil)
	}
	store.Class(balanceShape, outcome.NotReproduced, nil)
	store.Class(balanceShape, outcome.UnverifiedBudget, nil)

	idBalance := []model.Column{
		{Name: "id", TypeOID: oidInteger, TypeModifier: -1},
		{Name: "balance", TypeOID: oidNumeric, TypeModifier: typmodNumeric18x2},
	}
	store.Class(balanceShape, outcome.Value, &model.Example{
		Primary: result(idBalance, []string{"1", "10.50"}, []string{"2", secret}, []string{"3", "NULL"}),
		Shadow:  result(idBalance, []string{"1", "10.5"}, []string{"2", "3.01"}, []string{"3", "NULL"}),
	})

	record(amountShape, outcome.Eligible, outcome.Shadowed, 0, 30)
	for range 30 {
		store.Class(amountShape, outcome.ColumnShape, &model.Example{
			Primary: result([]model.Column{
				{Name: "id", TypeOID: oidInteger, TypeModifier: -1},
				{Name: "amount", TypeOID: oidNumeric, TypeModifier: typmodNumeric18x6},
			}),
			Shadow: result([]model.Column{
				{Name: "id", TypeOID: oidInteger, TypeModifier: -1},
				{Name: "amount", TypeOID: oidNumeric, TypeModifier: typmodNumeric18x2},
			}),
		})
	}

	record(cursorShape, outcome.NotEligible, outcome.Skipped, outcome.Cursor, 25)
	record(healthyShape, outcome.Eligible, outcome.Skipped, outcome.PrimaryFailed, 2)
	record("", outcome.Unknown, outcome.Dropped, outcome.ClassifierBacklog, 4)
	record(healthyShape, outcome.Eligible, outcome.Dropped, outcome.BreakerOpen, 6)

	for i := range 490 {
		store.ObserveLatency(time.Duration(200+i)*time.Microsecond, time.Duration(300+2*i)*time.Microsecond)
	}
	store.AddWarning("synchronous_standby_names is set on the primary; the recheck's one-round argument doesn't hold")
	return store
}

var fixtureVerdict = results.VerdictConfig{MinSamplesPerShape: 20, MinCoverage: 0.8, MaxUnverifiedFraction: 0.1}

func fixtureInput(t *testing.T, store *results.Store, isShowingValues bool) Input {
	t.Helper()
	summary := store.Summary()
	return Input{
		RunID: "20261222T090000Z-4f9a1c", PrimaryVersion: "18.1", ShadowVersion: "19.0",
		StartedAt: runStart, EndedAt: runEnd,
		Settings:   map[string]string{"run.warmup": "10m0s", "recheck.budget_fraction": "0.01", "classify.denied_views": "[app.sessions]"},
		ShowValues: isShowingValues, CanonicalMaxValueBytes: 1024,
		Summary: summary, Verdict: results.Compute(summary, fixtureVerdict), Types: fixedTypes{},
		ClientPrimaryTime: 112 * time.Second, RecheckPrimaryTime: 830 * time.Millisecond,
		Overhead: map[string]OverheadCount{
			"sampler": {Queries: 252_000, Time: 61 * time.Second},
			"catalog": {Queries: 140, Time: 2100 * time.Millisecond},
		},
	}
}

func TestGoldenReport(t *testing.T) {
	report := Build(context.Background(), fixtureInput(t, fixtureStore(t, "3.00"), false))
	directory := t.TempDir()
	writer := Writer{Dir: directory, RunID: report.Run.ID, TopN: 20}
	if err := writer.WriteFinal(report); err != nil {
		t.Fatal(err)
	}
	jsonPath, markdownPath := writer.FinalPaths()
	compareGolden(t, jsonPath, "testdata/report.golden.json")
	compareGolden(t, markdownPath, "testdata/report.golden.md")
}

func compareGolden(t *testing.T, path, goldenPath string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if *shouldUpdate {
		if err := os.WriteFile(goldenPath, got, 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("%v (run go test ./internal/report -update to create it)", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("%s differs from %s; run go test ./internal/report -update and review the diff", filepath.Base(path), goldenPath)
	}
}

func TestVerdictAndExamplesInTheReport(t *testing.T) {
	report := Build(context.Background(), fixtureInput(t, fixtureStore(t, "3.00"), true))
	if report.Verdict.Result != "fail" || strings.Join(report.Verdict.Reasons, ",") != "confirmed_mismatch,column_shape" {
		t.Fatalf("verdict %s %v", report.Verdict.Result, report.Verdict.Reasons)
	}
	if !report.Shapes[0].IsFailing || !report.Shapes[1].IsFailing || report.Shapes[2].IsFailing {
		t.Error("failing shapes aren't listed first")
	}
	balance := findShape(t, report, balanceShape)
	example := balance.Examples[0]
	if example.Class != "value" || example.Diff == nil {
		t.Fatalf("example %+v", example)
	}
	if got := rows(example.Diff.OnlyPrimary); got != "2, 3.00" {
		t.Errorf("only on the primary: %q, want the one changed row (10.50 and 10.5 are equal)", got)
	}
	if got := rows(example.Diff.OnlyShadow); got != "2, 3.01" {
		t.Errorf("only on the shadow: %q", got)
	}
	amount := findShape(t, report, amountShape)
	columns := amount.Examples[0].Columns
	if len(columns) != 2 || columns[0].IsChanged || !columns[1].IsChanged ||
		columns[1].PrimaryType != "numeric(18,6)" || columns[1].ShadowType != "numeric(18,2)" {
		t.Errorf("columns %+v", columns)
	}
	if report.Coverage.UnknownKind != 4 || report.Counts.Dropped["classifier_backlog"] != 4 {
		t.Errorf("unknown kind %d, classifier_backlog %d", report.Coverage.UnknownKind, report.Counts.Dropped["classifier_backlog"])
	}
	if report.Warmup.Seen != 1 || report.Counts.Seen != 527 {
		t.Errorf("warm-up seen %d, steady seen %d", report.Warmup.Seen, report.Counts.Seen)
	}
}

func findShape(t *testing.T, report Report, fingerprint string) Shape {
	t.Helper()
	for _, shape := range report.Shapes {
		if shape.Fingerprint == fingerprint {
			return shape
		}
	}
	t.Fatalf("no shape %s", fingerprint)
	return Shape{}
}

func rows(values [][]*string) string {
	var lines []string
	for _, row := range values {
		lines = append(lines, rowText(row))
	}
	return strings.Join(lines, "; ")
}

func TestNoValueAppearsWithoutShowValues(t *testing.T) {
	const secret = "48213.77"
	masked := Build(context.Background(), fixtureInput(t, fixtureStore(t, secret), false))
	shown := Build(context.Background(), fixtureInput(t, fixtureStore(t, secret), true))

	render := func(report Report) string {
		encoded, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		markdown, err := RenderMarkdown(report, 20)
		if err != nil {
			t.Fatal(err)
		}
		return string(encoded) + string(markdown)
	}
	if !strings.Contains(render(shown), secret) {
		t.Fatal("the value isn't in the report even with show_values, so this test proves nothing")
	}
	text := render(masked)
	for _, value := range []string{secret, "10.50", "10.5", "3.01"} {
		if strings.Contains(text, value) {
			t.Errorf("value %q appears with show_values off", value)
		}
	}

	balance := findShape(t, masked, balanceShape)
	if got := rows(balance.Examples[0].Diff.OnlyPrimary); got != "<integer #2>, <numeric(18,2) #2>" {
		t.Errorf("masked primary diff = %q", got)
	}
	// 10.50 and 10.5 are one canonical value, so they share #1, and 3.01 is
	// a third value: the masks show that only balance differs.
	if got := rows(balance.Examples[0].ShadowRows); got != "<integer #1>, <numeric(18,2) #1>; <integer #2>, <numeric(18,2) #3>; <integer #3>, NULL" {
		t.Errorf("masked shadow rows = %q", got)
	}
}

func TestInterimReportIsReplacedWhole(t *testing.T) {
	report := Build(context.Background(), fixtureInput(t, fixtureStore(t, "3.00"), false))
	writer := Writer{Dir: t.TempDir(), RunID: report.Run.ID}

	var waitGroup sync.WaitGroup
	stop := make(chan struct{})
	var readErrors []error
	waitGroup.Go(func() {
		reads := 0
		for {
			select {
			case <-stop:
				if reads == 0 {
					readErrors = append(readErrors, errors.New("the reader never read a report"))
				}
				return
			default:
			}
			data, err := os.ReadFile(writer.InterimPath())
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				readErrors = append(readErrors, err)
				return
			}
			var decoded Report
			if err := json.Unmarshal(data, &decoded); err != nil {
				readErrors = append(readErrors, err)
				return
			}
			if !decoded.Interim {
				readErrors = append(readErrors, errors.New("an interim report has interim false"))
				return
			}
			reads++
		}
	})
	for i := range 100 {
		report.Counts.Seen = int64(i)
		if err := writer.WriteInterim(report); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	waitGroup.Wait()
	for _, err := range readErrors {
		t.Error(err)
	}

	if err := writer.WriteFinal(report); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(writer.InterimPath()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the interim report is still there after the final one: %v", err)
	}
	entries, err := os.ReadDir(writer.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Errorf("directory holds %v, want the JSON and Markdown reports only", names)
	}
}

func TestRunID(t *testing.T) {
	id, err := NewRunID(time.Date(2026, 12, 22, 9, 3, 4, 0, time.FixedZone("CET", 3600)), bytes.NewReader([]byte{0xab, 0x01, 0xff}))
	if err != nil {
		t.Fatal(err)
	}
	if id != "20261222T080304Z-ab01ff" {
		t.Errorf("run ID = %s", id)
	}
	random, err := NewRunIDNow()
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^\d{8}T\d{6}Z-[0-9a-f]{6}$`).MatchString(random) {
		t.Errorf("run ID %s has the wrong form", random)
	}
}

func TestMarkdownHelpers(t *testing.T) {
	if got := codeFence("SELECT ```x```"); got != "````" {
		t.Errorf("fence = %q", got)
	}
	if got := tableCell("a|b\nc"); got != `a\|b c` {
		t.Errorf("cell = %q", got)
	}
	if got := codeSpan("<integer #2>"); got != "`<integer #2>`" {
		t.Errorf("code span = %q", got)
	}
	if got := codeSpan("a``b"); got != "```a``b```" {
		t.Errorf("code span around backticks = %q", got)
	}
	if got := codeSpan("`x"); got != "`` `x ``" {
		t.Errorf("code span starting with a backtick = %q", got)
	}
	if got := percent(0.8125); got != "81.3%" {
		t.Errorf("percent = %q", got)
	}
	empty := Histogram{Le: []float64{0.001}, Counts: []int64{0, 0}}
	if got := quantile(empty, 0.5); got != "n/a" {
		t.Errorf("quantile of nothing = %q", got)
	}
	overflow := Histogram{Le: []float64{0.001}, Counts: []int64{1, 9}}
	if got := quantile(overflow, 0.99); got != "> 1ms" {
		t.Errorf("quantile past the last bound = %q", got)
	}
	if got := plural(1, "shape", "shapes"); got != "1 shape" {
		t.Errorf("plural of one = %q", got)
	}
	if got := plural(104745, "read", "reads"); got != "104,745 reads" {
		t.Errorf("plural of many = %q", got)
	}
	for value, want := range map[int64]string{0: "0", 999: "999", 1000: "1,000", -1234567: "-1,234,567"} {
		if got := count(value); got != want {
			t.Errorf("count(%d) = %q, want %q", value, got, want)
		}
	}
	for value, want := range map[float64]string{283.351481: "4m43s", 13.820667: "13.8s", 1.2345: "1.23s", 0.348533: "349ms", 0.0012345: "1.23ms", 0.0000123: "12µs"} {
		if got := seconds(value); got != want {
			t.Errorf("seconds(%v) = %q, want %q", value, got, want)
		}
	}
}
