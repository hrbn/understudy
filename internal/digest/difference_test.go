package digest

import (
	"slices"
	"testing"

	"github.com/hrbn/understudy/internal/model"
)

func differenceRows(values ...[]string) [][][]byte {
	rows := make([][][]byte, len(values))
	for i, row := range values {
		for _, value := range row {
			if value == "NULL" {
				rows[i] = append(rows[i], nil)
				continue
			}
			rows[i] = append(rows[i], []byte(value))
		}
	}
	return rows
}

func rowStrings(rows [][][]byte) [][]string {
	var out [][]string
	for _, row := range rows {
		var values []string
		for _, value := range row {
			if value == nil {
				values = append(values, "NULL")
				continue
			}
			values = append(values, string(value))
		}
		out = append(out, values)
	}
	return out
}

var idAmount = []model.Column{{Name: "id", TypeOID: 23}, {Name: "amount", TypeOID: oidNumeric}}

func TestRowDifferenceIsAMultisetDifference(t *testing.T) {
	primary := differenceRows([]string{"1", "10.50"}, []string{"1", "10.50"}, []string{"2", "3"}, []string{"3", "NULL"})
	shadow := differenceRows([]string{"2", "3.00"}, []string{"1", "10.5"}, []string{"3", ""}, []string{"4", "7"})

	onlyPrimary, onlyShadow, isCut := RowDifference(idAmount, idAmount, primary, shadow, 1024, 20)

	if want := [][]string{{"1", "10.50"}, {"3", "NULL"}}; !slices.EqualFunc(rowStrings(onlyPrimary), want, slices.Equal) {
		t.Errorf("only on the primary = %v, want %v", rowStrings(onlyPrimary), want)
	}
	if want := [][]string{{"3", ""}, {"4", "7"}}; !slices.EqualFunc(rowStrings(onlyShadow), want, slices.Equal) {
		t.Errorf("only on the shadow = %v, want %v", rowStrings(onlyShadow), want)
	}
	if isCut {
		t.Error("isCut with fewer rows than the limit")
	}
}

func TestRowDifferenceOfEqualResultsIsEmpty(t *testing.T) {
	rows := differenceRows([]string{"1", "2.0"}, []string{"2", "1"})
	reordered := differenceRows([]string{"2", "1.000"}, []string{"1", "2"})
	onlyPrimary, onlyShadow, _ := RowDifference(idAmount, idAmount, rows, reordered, 1024, 20)
	if len(onlyPrimary) != 0 || len(onlyShadow) != 0 {
		t.Errorf("differences %v and %v between results that differ only in order and numeric form",
			rowStrings(onlyPrimary), rowStrings(onlyShadow))
	}
}

func TestRowDifferenceStopsAtTheLimit(t *testing.T) {
	var primary, shadow [][][]byte
	for i := range 30 {
		primary = append(primary, [][]byte{{byte('a' + i%26), byte(i)}})
		shadow = append(shadow, [][]byte{{byte('A' + i%26), byte(i)}})
	}
	columns := []model.Column{{Name: "code", TypeOID: 25}}
	onlyPrimary, onlyShadow, isCut := RowDifference(columns, columns, primary, shadow, 1024, 20)
	if len(onlyPrimary) != 20 || len(onlyShadow) != 20 || !isCut {
		t.Errorf("kept %d and %d rows, isCut %v; want 20, 20, true", len(onlyPrimary), len(onlyShadow), isCut)
	}
}

func TestRowDifferenceComparesLongValuesRaw(t *testing.T) {
	primary := differenceRows([]string{"1", "1.50"})
	shadow := differenceRows([]string{"1", "1.5"})
	onlyPrimary, onlyShadow, _ := RowDifference(idAmount, idAmount, primary, shadow, 3, 20)
	if len(onlyPrimary) != 1 || len(onlyShadow) != 1 {
		t.Error("values over canonical_max_value_bytes were canonicalized")
	}
}
