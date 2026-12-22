// Package digest computes result digests: a row count, raw and canonical
// 128-bit multiset hashes of the rows, and the column shape. Two results with
// the same rows in a different order have the same digest.
package digest

import (
	"encoding/binary"
	"slices"
	"sync"

	"github.com/zeebo/xxh3"

	"github.com/hrbn/understudy/internal/model"
)

// DefaultCanonicalMaxValueBytes is compare.canonical_max_value_bytes's
// default. Larger values are hashed raw in both hashes.
const DefaultCanonicalMaxValueBytes = 4 << 10

// Equal reports whether two digests describe the same result: the same row
// count, canonical hash and column shape. Column shape is each column's name,
// type OID, type modifier and format, in order. Table OIDs and attribute
// numbers aren't compared, because they're local to each cluster. Across
// servers, user-defined type OIDs must be mapped to names before Equal is
// called.
func Equal(left, right model.Digest) bool {
	return left.RowCount == right.RowCount &&
		left.Canonical == right.Canonical &&
		SameShape(left.Columns, right.Columns)
}

// SameShape reports whether two column lists have the same shape.
func SameShape(left, right []model.Column) bool {
	return slices.EqualFunc(left, right, model.Column.SameShape)
}

// Hasher computes one digest at a time. Call Begin, then Row for each row,
// then End. Row doesn't allocate.
type Hasher struct {
	canonicalMaxValueBytes int
	columns                []model.Column
	kinds                  []valueKind
	raw                    *xxh3.Hasher128
	canonical              *xxh3.Hasher128
	rawSum                 model.Hash128
	canonicalSum           model.Hash128
	rowCount               int64
	lengthPrefix           [4]byte
	scratch                []byte
}

var hashers = sync.Pool{
	New: func() any {
		return &Hasher{
			raw:       xxh3.New128(),
			canonical: xxh3.New128(),
		}
	},
}

// Acquire returns a Hasher from a pool. canonicalMaxValueBytes is the size
// above which values are hashed raw in both hashes.
func Acquire(canonicalMaxValueBytes int) *Hasher {
	hasher := hashers.Get().(*Hasher)
	hasher.canonicalMaxValueBytes = canonicalMaxValueBytes
	// A canonical form is at most its value plus a numeric header, or 24 bytes
	// for a re-formatted float, so canonicalize never grows the scratch buffer.
	if needed := canonicalMaxValueBytes + 32; cap(hasher.scratch) < needed {
		hasher.scratch = make([]byte, 0, needed)
	}
	return hasher
}

// Release returns the Hasher to the pool. The Hasher must not be used after.
func (h *Hasher) Release() {
	h.columns = nil
	hashers.Put(h)
}

// Begin starts a digest for a result with these columns.
func (h *Hasher) Begin(columns []model.Column) {
	h.columns = slices.Clone(columns)
	h.kinds = h.kinds[:0]
	for _, column := range columns {
		h.kinds = append(h.kinds, kindOf(column.TypeOID, column.Format))
	}
	h.rawSum = model.Hash128{}
	h.canonicalSum = model.Hash128{}
	h.rowCount = 0
}

// Row adds one row. A nil value is NULL. values must have one entry per
// column.
func (h *Hasher) Row(values [][]byte) {
	h.raw.Reset()
	h.canonical.Reset()
	for i, value := range values {
		h.writeValue(h.raw, value)
		kind := kindOther
		if i < len(h.kinds) {
			kind = h.kinds[i]
		}
		if kind != kindOther && value != nil && len(value) <= h.canonicalMaxValueBytes {
			h.writeValue(h.canonical, canonicalize(kind, value, h.scratch))
		} else {
			h.writeValue(h.canonical, value)
		}
	}
	h.rawSum = add(h.rawSum, toHash(h.raw.Sum128()))
	h.canonicalSum = add(h.canonicalSum, toHash(h.canonical.Sum128()))
	h.rowCount++
}

// writeValue writes the value prefixed by its length, with NULL as length -1,
// so NULL and the empty string differ and values can't run together.
func (h *Hasher) writeValue(target *xxh3.Hasher128, value []byte) {
	length := int32(len(value)) //nolint:gosec // G115: a protocol message is under 1 GiB.
	if value == nil {
		length = -1
	}
	binary.BigEndian.PutUint32(h.lengthPrefix[:], uint32(length))
	_, _ = target.Write(h.lengthPrefix[:])
	_, _ = target.Write(value)
}

// End returns the digest of the rows added since Begin.
func (h *Hasher) End() model.Digest {
	return model.Digest{
		RowCount:  h.rowCount,
		Raw:       h.rawSum,
		Canonical: h.canonicalSum,
		Columns:   h.columns,
	}
}

func toHash(sum xxh3.Uint128) model.Hash128 {
	return model.Hash128{Hi: sum.Hi, Lo: sum.Lo}
}
