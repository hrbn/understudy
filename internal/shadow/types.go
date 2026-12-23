package shadow

import (
	"math"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/model"
)

// unmappedTypeOID replaces a shadow type OID whose type the primary
// doesn't have, so it never equals a primary OID by chance.
const unmappedTypeOID = math.MaxUint32

// TypeMapper translates user-defined type OIDs between the two clusters by
// type name. Built-in types have the same OIDs on both.
type TypeMapper struct {
	primary func() *catalog.Snapshot
	shadow  func() *catalog.Snapshot
}

// NewTypeMapper returns a mapper over the current snapshots of both
// catalogs.
func NewTypeMapper(primary, shadow func() *catalog.Snapshot) *TypeMapper {
	return &TypeMapper{primary: primary, shadow: shadow}
}

// ShadowParamOIDs maps the primary's parameter type OIDs to the shadow's.
// A user-defined type the shadow lacks becomes 0, so the server infers the
// type. The input isn't changed.
func (m *TypeMapper) ShadowParamOIDs(oids []uint32) []uint32 {
	var mapped []uint32
	for i, oid := range oids {
		if oid < catalog.FirstUserOID {
			continue
		}
		if mapped == nil {
			mapped = append([]uint32(nil), oids...)
		}
		mapped[i] = 0
		if name, found := lookupTypeName(m.primary, oid); found {
			if shadowOID, found := lookupTypeOID(m.shadow, name); found {
				mapped[i] = shadowOID
			}
		}
	}
	if mapped == nil {
		return oids
	}
	return mapped
}

// PrimaryColumns maps the shadow's user-defined column type OIDs to the
// primary's, so the first pass compares types by name. The input isn't
// changed.
func (m *TypeMapper) PrimaryColumns(columns []model.Column) []model.Column {
	var mapped []model.Column
	for i, column := range columns {
		if column.TypeOID < catalog.FirstUserOID {
			continue
		}
		if mapped == nil {
			mapped = append([]model.Column(nil), columns...)
		}
		mapped[i].TypeOID = unmappedTypeOID
		if name, found := lookupTypeName(m.shadow, column.TypeOID); found {
			if primaryOID, found := lookupTypeOID(m.primary, name); found {
				mapped[i].TypeOID = primaryOID
			}
		}
	}
	if mapped == nil {
		return columns
	}
	return mapped
}

func lookupTypeName(snapshots func() *catalog.Snapshot, oid uint32) (string, bool) {
	snapshot := snapshots()
	if snapshot == nil {
		return "", false
	}
	return snapshot.TypeName(oid)
}

func lookupTypeOID(snapshots func() *catalog.Snapshot, name string) (uint32, bool) {
	snapshot := snapshots()
	if snapshot == nil {
		return 0, false
	}
	return snapshot.TypeOID(name)
}
