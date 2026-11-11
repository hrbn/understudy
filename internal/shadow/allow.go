package shadow

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/compare"
	"github.com/hrbn/understudy/internal/model"
)

// ColumnAllowance is one compare.allow_column_shape entry. Column is
// schema.table.column, or table.column in public; From and To are written
// as format_type prints them.
type ColumnAllowance struct {
	Column string
	From   string
	To     string
}

// TypeFormatter is a catalog loader's format_type lookup.
type TypeFormatter interface {
	FormatType(ctx context.Context, typeOID uint32, typmod int32) (string, error)
}

// ColumnResolver is the primary catalog loader's column lookup.
type ColumnResolver interface {
	TypeFormatter
	ResolveColumn(ctx context.Context, schema, table, column string) (catalog.ResolvedColumn, bool, error)
}

type columnKey struct {
	tableOID        uint32
	attributeNumber uint16
}

// AllowList matches column-shape differences against the allow list.
// Refresh resolves each entry's column to the primary's table OID and
// attribute number; it runs after each primary catalog refresh.
type AllowList struct {
	entries []ColumnAllowance
	primary ColumnResolver
	shadow  TypeFormatter
	logger  *slog.Logger

	mutex    sync.RWMutex
	byColumn map[columnKey][]ColumnAllowance
}

// formatTimeout bounds a format_type lookup made during a comparison. The
// loaders cache each answer, so it runs once per type.
const formatTimeout = 2 * time.Second

// NewAllowList returns an allow list with no column resolved yet. It
// fails on an entry whose column name has the wrong form.
func NewAllowList(entries []ColumnAllowance, primary ColumnResolver, shadow TypeFormatter, logger *slog.Logger) (*AllowList, error) {
	for _, entry := range entries {
		if _, _, _, err := splitColumn(entry.Column); err != nil {
			return nil, err
		}
	}
	return &AllowList{entries: entries, primary: primary, shadow: shadow, logger: logger, byColumn: map[columnKey][]ColumnAllowance{}}, nil
}

// Refresh resolves every entry on the primary. An entry whose column
// doesn't exist is logged and matches nothing.
func (l *AllowList) Refresh(ctx context.Context) error {
	resolved := map[columnKey][]ColumnAllowance{}
	for _, entry := range l.entries {
		schema, table, column, err := splitColumn(entry.Column)
		if err != nil {
			return err
		}
		found, isFound, err := l.primary.ResolveColumn(ctx, schema, table, column)
		if err != nil {
			return err
		}
		if !isFound {
			l.logger.Warn("compare.allow_column_shape column not found on the primary", "column", entry.Column)
			continue
		}
		key := columnKey{found.TableOID, found.AttributeNumber}
		resolved[key] = append(resolved[key], entry)
	}
	l.mutex.Lock()
	l.byColumn = resolved
	l.mutex.Unlock()
	return nil
}

// Allowed is the compare.AllowFunc. shadowColumn carries the primary's OID
// for a user-defined type (TypeMapper.PrimaryColumns), so those are
// formatted with the primary's catalog.
func (l *AllowList) Allowed(primaryColumn, shadowColumn model.Column) bool {
	if primaryColumn.TableOID == 0 || primaryColumn.Name != shadowColumn.Name || primaryColumn.Format != shadowColumn.Format {
		return false
	}
	l.mutex.RLock()
	entries := l.byColumn[columnKey{primaryColumn.TableOID, primaryColumn.AttributeNumber}]
	l.mutex.RUnlock()
	if len(entries) == 0 {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), formatTimeout)
	defer cancel()
	from, err := l.primary.FormatType(ctx, primaryColumn.TypeOID, primaryColumn.TypeModifier)
	if err != nil {
		return false
	}
	shadowFormatter := l.shadow
	if shadowColumn.TypeOID >= catalog.FirstUserOID {
		shadowFormatter = l.primary
	}
	to, err := shadowFormatter.FormatType(ctx, shadowColumn.TypeOID, shadowColumn.TypeModifier)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if entry.From == from && entry.To == to {
			return true
		}
	}
	return false
}

var _ compare.AllowFunc = (*AllowList)(nil).Allowed

func splitColumn(name string) (schema, table, column string, err error) {
	parts := strings.Split(name, ".")
	switch len(parts) {
	case 2:
		return "public", parts[0], parts[1], nil
	case 3:
		return parts[0], parts[1], parts[2], nil
	}
	return "", "", "", fmt.Errorf("shadow: compare.allow_column_shape column %q isn't table.column or schema.table.column", name)
}
