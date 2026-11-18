package digest

import (
	"encoding/binary"

	"github.com/hrbn/understudy/internal/model"
)

// RowDifference returns the rows only in primaryRows and the rows only in
// shadowRows, as a multiset difference: a row the primary returned twice
// and the shadow once appears once in onlyPrimary. Rows are compared on the
// canonical values the digest's canonical hash uses, so a numeric written
// as 1.50 on one side and 1.5 on the other doesn't differ. Each side is cut
// to limit rows, in the order the rows came; isCut reports whether either
// side had more.
func RowDifference(primaryColumns, shadowColumns []model.Column, primaryRows, shadowRows [][][]byte,
	canonicalMaxValueBytes, limit int,
) (onlyPrimary, onlyShadow [][][]byte, isCut bool) {
	primaryKeys := rowKeys(primaryColumns, primaryRows, canonicalMaxValueBytes)
	shadowKeys := rowKeys(shadowColumns, shadowRows, canonicalMaxValueBytes)

	unmatchedByKey := map[string]int{}
	for _, key := range shadowKeys {
		unmatchedByKey[key]++
	}
	isMatched := make([]bool, len(primaryRows))
	for i, key := range primaryKeys {
		if unmatchedByKey[key] > 0 {
			unmatchedByKey[key]--
			isMatched[i] = true
		}
	}
	for i, row := range primaryRows {
		if isMatched[i] {
			continue
		}
		if len(onlyPrimary) == limit {
			isCut = true
			break
		}
		onlyPrimary = append(onlyPrimary, row)
	}
	for i, key := range shadowKeys {
		if unmatchedByKey[key] == 0 {
			continue
		}
		unmatchedByKey[key]--
		if len(onlyShadow) == limit {
			isCut = true
			break
		}
		onlyShadow = append(onlyShadow, shadowRows[i])
	}
	return onlyPrimary, onlyShadow, isCut
}

// CanonicalValue returns the form of value the canonical hash reads for a
// column: numeric and float values in a canonical form, every other value,
// and any value over canonicalMaxValueBytes, unchanged. A nil value (NULL)
// stays nil.
func CanonicalValue(column model.Column, value []byte, canonicalMaxValueBytes int) []byte {
	kind := kindOf(column.TypeOID, column.Format)
	if kind == kindOther || value == nil || len(value) > canonicalMaxValueBytes {
		return value
	}
	return canonicalize(kind, value, make([]byte, 0, len(value)+32))
}

// rowKeys encodes each row's canonical values, length-prefixed with NULL
// as -1, the same encoding the canonical hash reads.
func rowKeys(columns []model.Column, rows [][][]byte, canonicalMaxValueBytes int) []string {
	keys := make([]string, len(rows))
	var key []byte
	var lengthPrefix [4]byte
	for i, row := range rows {
		key = key[:0]
		for j, value := range row {
			canonical := value
			if j < len(columns) {
				canonical = CanonicalValue(columns[j], value, canonicalMaxValueBytes)
			}
			length := int32(len(canonical)) //nolint:gosec // G115: a protocol message is under 1 GiB.
			if value == nil {
				length = -1
			}
			binary.BigEndian.PutUint32(lengthPrefix[:], uint32(length))
			key = append(key, lengthPrefix[:]...)
			key = append(key, canonical...)
		}
		keys[i] = string(key)
	}
	return keys
}
