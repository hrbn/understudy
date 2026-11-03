package digest

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/hrbn/understudy/internal/model"
)

var textColumns = []model.Column{
	{Name: "id", TypeOID: 20},
	{Name: "amount", TypeOID: oidNumeric},
}

func digestOf(columns []model.Column, rows [][][]byte) model.Digest {
	hasher := Acquire(DefaultCanonicalMaxValueBytes)
	defer hasher.Release()
	hasher.Begin(columns)
	for _, row := range rows {
		hasher.Row(row)
	}
	return hasher.End()
}

func textRows(values ...[2]string) [][][]byte {
	rows := make([][][]byte, 0, len(values))
	for _, pair := range values {
		rows = append(rows, [][]byte{[]byte(pair[0]), []byte(pair[1])})
	}
	return rows
}

func TestShuffleKeepsDigest(t *testing.T) {
	rows := make([][][]byte, 0, 200)
	for i := range 200 {
		rows = append(rows, [][]byte{fmt.Appendf(nil, "%d", i), fmt.Appendf(nil, "%d.50", i)})
	}
	want := digestOf(textColumns, rows)
	shuffled := append([][][]byte(nil), rows...)
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	got := digestOf(textColumns, shuffled)
	if got.Raw != want.Raw || got.Canonical != want.Canonical || got.RowCount != want.RowCount {
		t.Fatal("shuffling rows changed the digest")
	}
}

func TestChangedValueChangesDigest(t *testing.T) {
	before := digestOf(textColumns, textRows([2]string{"1", "10.5"}, [2]string{"2", "3"}))
	after := digestOf(textColumns, textRows([2]string{"1", "10.6"}, [2]string{"2", "3"}))
	if before.Raw == after.Raw || before.Canonical == after.Canonical {
		t.Fatal("changing one value didn't change the hashes")
	}
	if Equal(before, after) {
		t.Fatal("Equal reported different results as equal")
	}
}

func TestDuplicateRowsCount(t *testing.T) {
	rowA, rowB, rowC := [2]string{"1", "1"}, [2]string{"2", "2"}, [2]string{"3", "3"}
	first := digestOf(textColumns, textRows(rowA, rowA, rowB))
	second := digestOf(textColumns, textRows(rowB, rowC, rowC))
	if first.Canonical == second.Canonical {
		t.Fatal("[a, a, b] and [b, c, c] have the same hash; an XOR combiner would")
	}
}

func TestCanonicalNumericEquality(t *testing.T) {
	one := digestOf(textColumns, textRows([2]string{"1", "1.0"}))
	two := digestOf(textColumns, textRows([2]string{"1", "1.00"}))
	if one.Canonical != two.Canonical {
		t.Error("1.0 and 1.00 differ canonically")
	}
	if one.Raw == two.Raw {
		t.Error("1.0 and 1.00 are equal raw")
	}
	if !Equal(one, two) {
		t.Error("Equal must use the canonical hash")
	}
}

func TestNullDiffersFromEmptyString(t *testing.T) {
	columns := []model.Column{{Name: "note", TypeOID: 25}}
	null := digestOf(columns, [][][]byte{{nil}})
	empty := digestOf(columns, [][][]byte{{[]byte{}}})
	if null.Raw == empty.Raw || null.Canonical == empty.Canonical {
		t.Fatal("NULL and the empty string hash the same")
	}
}

func TestValuesDontRunTogether(t *testing.T) {
	columns := []model.Column{{Name: "a", TypeOID: 25}, {Name: "b", TypeOID: 25}}
	first := digestOf(columns, [][][]byte{{[]byte("ab"), []byte("c")}})
	second := digestOf(columns, [][][]byte{{[]byte("a"), []byte("bc")}})
	if first.Raw == second.Raw {
		t.Fatal("('ab', 'c') and ('a', 'bc') hash the same")
	}
}

func TestLargeValuesHashedRaw(t *testing.T) {
	hasher := Acquire(4)
	defer hasher.Release()
	hasher.Begin([]model.Column{{Name: "n", TypeOID: oidNumeric}})
	hasher.Row([][]byte{[]byte("1.50000")})
	long := hasher.End()
	hasher.Begin([]model.Column{{Name: "n", TypeOID: oidNumeric}})
	hasher.Row([][]byte{[]byte("1.5")})
	short := hasher.End()
	if long.Canonical == short.Canonical {
		t.Fatal("a value over the limit was canonicalized")
	}
}

func TestColumnShape(t *testing.T) {
	primary := []model.Column{{Name: "amount", TableOID: 16384, AttributeNumber: 3, TypeOID: oidNumeric, TypeModifier: 18<<16 | 6 + 4}}
	shadowSameShape := []model.Column{{Name: "amount", TableOID: 24601, AttributeNumber: 5, TypeOID: oidNumeric, TypeModifier: 18<<16 | 6 + 4}}
	shadowNarrowed := []model.Column{{Name: "amount", TableOID: 16384, AttributeNumber: 3, TypeOID: oidNumeric, TypeModifier: 18<<16 | 2 + 4}}
	if !SameShape(primary, shadowSameShape) {
		t.Error("different table OIDs and attribute numbers must not change the shape")
	}
	if SameShape(primary, shadowNarrowed) {
		t.Error("a different type modifier must change the shape")
	}
	if SameShape(primary, append(primary, model.Column{Name: "extra", TypeOID: 25})) {
		t.Error("an extra column must change the shape")
	}
}

func TestRowDoesNotAllocate(t *testing.T) {
	columns := []model.Column{
		{Name: "id", TypeOID: 20},
		{Name: "a", TypeOID: 23}, {Name: "b", TypeOID: 23}, {Name: "c", TypeOID: 23}, {Name: "d", TypeOID: 23},
		{Name: "price", TypeOID: oidNumeric}, {Name: "cost", TypeOID: oidNumeric},
		{Name: "label", TypeOID: 25}, {Name: "note", TypeOID: 25},
		{Name: "ratio", TypeOID: oidFloat8},
	}
	row := [][]byte{
		[]byte("123456"), []byte("1"), []byte("2"), []byte("3"), []byte("4"),
		[]byte("19.90"), []byte("7.250"), []byte("label value 20 chars"), nil, []byte("0.1"),
	}
	hasher := Acquire(DefaultCanonicalMaxValueBytes)
	defer hasher.Release()
	hasher.Begin(columns)
	allocations := testing.AllocsPerRun(1000, func() { hasher.Row(row) })
	if allocations != 0 {
		t.Fatalf("Row allocated %.1f times per row", allocations)
	}
}

func BenchmarkRow10Columns(b *testing.B) {
	columns := make([]model.Column, 10)
	row := make([][]byte, 10)
	for i := range columns {
		columns[i] = model.Column{Name: fmt.Sprintf("c%d", i), TypeOID: 25}
		row[i] = []byte("twenty character text")
	}
	columns[3].TypeOID, row[3] = oidNumeric, []byte("1234.5600")
	hasher := Acquire(DefaultCanonicalMaxValueBytes)
	defer hasher.Release()
	hasher.Begin(columns)
	b.ReportAllocs()
	for b.Loop() {
		hasher.Row(row)
	}
}
