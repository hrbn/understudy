package compare

import (
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/hrbn/understudy/internal/digest"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
)

var (
	amountColumn  = model.Column{Name: "amount", TableOID: 16400, AttributeNumber: 2, TypeOID: 1700, TypeModifier: 18<<16 | 6 + 4}
	narrowColumn  = model.Column{Name: "amount", TableOID: 17000, AttributeNumber: 2, TypeOID: 1700, TypeModifier: 18<<16 | 2 + 4}
	idColumn      = model.Column{Name: "id", TableOID: 16400, AttributeNumber: 1, TypeOID: 20}
	renamedColumn = model.Column{Name: "identifier", TableOID: 16400, AttributeNumber: 1, TypeOID: 20}
)

func digestOf(columns []model.Column, rows int64, canonical, raw uint64) model.Digest {
	return model.Digest{RowCount: rows, Canonical: model.Hash128{Lo: canonical}, Raw: model.Hash128{Lo: raw}, Columns: columns}
}

// TestFirstPassTable has one case per row of the design's first-pass table,
// in the table's order, plus the cases that show the order matters.
func TestFirstPassTable(t *testing.T) {
	columns := []model.Column{idColumn, amountColumn}
	base := digestOf(columns, 3, 10, 20)
	allowAmount := func(primaryColumn, shadowColumn model.Column) bool {
		return primaryColumn.Name == "amount" && shadowColumn.Name == "amount"
	}
	cases := []struct {
		name         string
		p0, s        model.Digest
		p0Err, sErr  model.SQLSTATE
		allowed      AllowFunc
		wantResult   FirstPassResult
		wantClass    outcome.Class
		wantCategory Category
	}{
		{name: "column shape differs", p0: base, s: digestOf([]model.Column{idColumn, narrowColumn}, 3, 10, 20),
			wantResult: ColumnShapeMismatch, wantClass: outcome.ColumnShape},
		{name: "column renamed", p0: base, s: digestOf([]model.Column{renamedColumn, amountColumn}, 3, 10, 20),
			wantResult: ColumnShapeMismatch, wantClass: outcome.ColumnShape},
		{name: "column count differs", p0: base, s: digestOf([]model.Column{idColumn}, 3, 10, 20),
			wantResult: ColumnShapeMismatch, wantClass: outcome.ColumnShape},
		{name: "column shape beats a value difference", p0: base, s: digestOf([]model.Column{idColumn, narrowColumn}, 4, 99, 99),
			wantResult: ColumnShapeMismatch, wantClass: outcome.ColumnShape},
		{name: "allowed column shape with equal values", p0: base, s: digestOf([]model.Column{idColumn, narrowColumn}, 3, 10, 21),
			allowed: allowAmount, wantResult: Match, wantClass: outcome.Representation},
		{name: "allowed column shape with changed values", p0: base, s: digestOf([]model.Column{idColumn, narrowColumn}, 3, 11, 21),
			allowed: allowAmount, wantResult: Candidate, wantClass: outcome.Value},
		{name: "both fail with the same SQLSTATE", p0Err: "22012", sErr: "22012",
			wantResult: Match, wantClass: outcome.Match},
		{name: "S fails with an infrastructure error", p0: base, sErr: "08006",
			wantResult: ShadowFailure, wantCategory: Infrastructure},
		{name: "S fails with a timeout", p0: base, sErr: "57014",
			wantResult: ShadowFailure, wantCategory: TimeoutOrLock},
		{name: "S fails with a missing grant", p0: base, sErr: "42501",
			wantResult: ShadowFailure, wantCategory: Configuration},
		{name: "S fails with an undefined function", p0: base, sErr: "42883",
			wantResult: Candidate, wantClass: outcome.Error},
		{name: "S fails with a read-only violation", p0: base, sErr: "25006",
			wantResult: ShadowFailure, wantCategory: ReadOnlyViolation},
		{name: "both fail, S outside the query-error category", p0Err: "22012", sErr: "57014",
			wantResult: ShadowFailure, wantCategory: TimeoutOrLock},
		{name: "only P0 fails", p0Err: "22012", s: base,
			wantResult: Candidate, wantClass: outcome.Error},
		{name: "only S fails", p0: base, sErr: "22012",
			wantResult: Candidate, wantClass: outcome.Error},
		{name: "both fail with different query errors", p0Err: "22012", sErr: "22003",
			wantResult: Candidate, wantClass: outcome.Error},
		{name: "row count differs", p0: base, s: digestOf(columns, 4, 10, 20),
			wantResult: Candidate, wantClass: outcome.RowCount},
		{name: "row count beats a hash difference", p0: base, s: digestOf(columns, 4, 11, 21),
			wantResult: Candidate, wantClass: outcome.RowCount},
		{name: "canonical hash differs", p0: base, s: digestOf(columns, 3, 11, 21),
			wantResult: Candidate, wantClass: outcome.Value},
		{name: "canonical equal, raw differs", p0: base, s: digestOf(columns, 3, 10, 21),
			wantResult: Match, wantClass: outcome.Representation},
		{name: "all equal", p0: base, s: base,
			wantResult: Match, wantClass: outcome.Match},
		{name: "P0 fails outside the query-error category", p0Err: "57014", s: base,
			wantResult: PrimaryFailure, wantCategory: TimeoutOrLock},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			decision := FirstPass(testCase.p0, testCase.s, testCase.p0Err, testCase.sErr, testCase.allowed)
			if decision.Result != testCase.wantResult || decision.Class != testCase.wantClass || decision.Category != testCase.wantCategory {
				t.Fatalf("got %s/%s/%s, want %s/%s/%s", decision.Result, decision.Class, decision.Category,
					testCase.wantResult, testCase.wantClass, testCase.wantCategory)
			}
		})
	}
}

func TestAllowedColumnsAreCounted(t *testing.T) {
	p0 := digestOf([]model.Column{idColumn, amountColumn}, 1, 1, 1)
	s := digestOf([]model.Column{idColumn, narrowColumn}, 1, 1, 1)
	decision := FirstPass(p0, s, "", "", func(model.Column, model.Column) bool { return true })
	if decision.AllowedColumns != 1 {
		t.Fatalf("allowed columns = %d, want 1", decision.AllowedColumns)
	}
}

// TestGeneratedResults hashes generated results with the digest package:
// shuffled rows must match, and one changed value must not.
func TestGeneratedResults(t *testing.T) {
	columns := []model.Column{
		{Name: "id", TypeOID: 20},
		{Name: "amount", TypeOID: 1700},
		{Name: "note", TypeOID: 25},
	}
	source := rand.New(rand.NewPCG(1, 2))
	for trial := range 200 {
		rows := generateRows(source, 1+source.IntN(50))
		shuffled := cloneRows(rows)
		source.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		changed := cloneRows(rows)
		row, column := source.IntN(len(changed)), source.IntN(len(columns))
		changed[row][column] = append(changed[row][column], 'x')

		original := hashRows(columns, rows)
		if decision := FirstPass(original, hashRows(columns, shuffled), "", "", nil); decision.Class != outcome.Match {
			t.Fatalf("trial %d: shuffled rows gave %s, want match", trial, decision.Class)
		}
		if decision := FirstPass(original, hashRows(columns, changed), "", "", nil); decision.Result != Candidate {
			t.Fatalf("trial %d: a changed value gave %s, want a candidate", trial, decision.Result)
		}
	}
}

func generateRows(source *rand.Rand, count int) [][][]byte {
	rows := make([][][]byte, count)
	for i := range rows {
		rows[i] = [][]byte{
			[]byte(strconv.Itoa(source.IntN(1000))),
			[]byte(strconv.Itoa(source.IntN(100)) + "." + strconv.Itoa(source.IntN(100))),
			[]byte("note " + strconv.Itoa(source.IntN(10))),
		}
	}
	return rows
}

func cloneRows(rows [][][]byte) [][][]byte {
	clone := make([][][]byte, len(rows))
	for i, row := range rows {
		clone[i] = make([][]byte, len(row))
		for j, value := range row {
			clone[i][j] = append([]byte(nil), value...)
		}
	}
	return clone
}

func hashRows(columns []model.Column, rows [][][]byte) model.Digest {
	hasher := digest.Acquire(4096)
	defer hasher.Release()
	hasher.Begin(columns)
	for _, row := range rows {
		hasher.Row(row)
	}
	return hasher.End()
}

func TestEqual(t *testing.T) {
	left := model.Result{Digest: digestOf([]model.Column{idColumn, amountColumn}, 2, 5, 6)}
	narrowed := model.Result{Digest: digestOf([]model.Column{idColumn, narrowColumn}, 2, 5, 7)}
	if Equal(left, narrowed, nil) {
		t.Fatal("a column-shape difference compared equal with no allow list")
	}
	if !Equal(left, narrowed, func(model.Column, model.Column) bool { return true }) {
		t.Fatal("an allowed column-shape difference compared unequal")
	}
	if !Equal(model.Result{SQLSTATE: "22012"}, model.Result{SQLSTATE: "22012"}, nil) {
		t.Fatal("the same error compared unequal")
	}
	if Equal(model.Result{SQLSTATE: "22012"}, left, nil) {
		t.Fatal("an error compared equal to a result")
	}
}
