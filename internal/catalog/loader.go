package catalog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/sqlconn"
)

// Querier runs a catalog query with text parameters. *sqlconn.Conn
// implements it.
type Querier interface {
	QueryRows(ctx context.Context, sql string, params ...string) ([]sqlconn.Row, error)
}

// Scope says what a loader reads.
type Scope uint8

const (
	// FullScope reads everything the classifier needs, from the primary.
	FullScope Scope = iota + 1
	// TypesScope reads only the version and user-defined types, from the
	// shadow, for mapping type OIDs by name.
	TypesScope
)

// LoaderConfig holds a loader's settings.
type LoaderConfig struct {
	Scope Scope
	// Side is "primary" or "shadow", for logs.
	Side         string
	Publication  string
	Refresh      time.Duration
	QueryTimeout time.Duration
	// Settings are the allowlisted settings whose server and role defaults
	// the snapshot keeps.
	Settings []string
}

// snapshotIDs numbers snapshots across all loaders, so no two snapshots
// share an ID.
var snapshotIDs atomic.Uint64

// Loader keeps one server's current snapshot and refreshes it.
type Loader struct {
	querier Querier
	config  LoaderConfig
	clock   model.Clock
	// charger receives each refresh's duration on the primary; nil for the
	// shadow, whose queries cost the primary nothing.
	charger model.Charger
	// breaker receives each shadow refresh as an attempt; nil for the
	// primary.
	breaker model.BreakerReporter
	logger  *slog.Logger

	current atomic.Pointer[Snapshot]

	formatMutex     sync.Mutex
	formattedByType map[formatKey]string
}

type formatKey struct {
	oid    uint32
	typmod int32
}

// NewLoader returns a loader. charger and breaker may be nil.
func NewLoader(querier Querier, config LoaderConfig, clock model.Clock, charger model.Charger,
	breaker model.BreakerReporter, logger *slog.Logger,
) *Loader {
	return &Loader{
		querier: querier, config: config, clock: clock, charger: charger, breaker: breaker,
		logger: logger, formattedByType: map[formatKey]string{},
	}
}

// Snapshot returns the current snapshot, or nil before the first load.
func (l *Loader) Snapshot() *Snapshot { return l.current.Load() }

// Run refreshes the snapshot every Refresh interval until ctx ends. A failed
// refresh keeps the previous snapshot.
func (l *Loader) Run(ctx context.Context) {
	for {
		timer := l.clock.NewTimer(l.config.Refresh)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
		}
		if err := l.Load(ctx); err != nil && ctx.Err() == nil {
			l.logger.Warn("catalog refresh failed", "side", l.config.Side, "error", err)
		}
	}
}

// Load reads a new snapshot and swaps it in.
func (l *Loader) Load(ctx context.Context) error {
	started := l.clock.Now()
	snapshot, err := l.read(ctx)
	if l.charger != nil {
		l.charger.Charge("catalog", l.clock.Now().Sub(started))
	}
	if l.breaker != nil {
		l.breaker.Attempt(err == nil || errors.Is(err, context.Canceled))
	}
	if err != nil {
		return fmt.Errorf("catalog: %s: %w", l.config.Side, err)
	}
	l.current.Store(snapshot)
	return nil
}

func (l *Loader) query(ctx context.Context, sql string, params ...string) ([]sqlconn.Row, error) {
	queryContext, cancel := context.WithTimeout(ctx, l.config.QueryTimeout)
	defer cancel()
	return l.querier.QueryRows(queryContext, sql, params...)
}

func (l *Loader) read(ctx context.Context) (*Snapshot, error) {
	parts := Parts{ID: snapshotIDs.Add(1), Publication: Publication{Name: l.config.Publication}}
	if _, err := l.query(ctx, qualifyNamesQuery); err != nil {
		return nil, err
	}
	rows, err := l.query(ctx, versionQuery)
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 {
		return nil, errors.New("version query returned no row")
	}
	if parts.ServerVersionNum, err = strconv.Atoi(text(rows[0][0])); err != nil {
		return nil, fmt.Errorf("server_version_num: %w", err)
	}
	parts.Database = text(rows[0][1])
	if parts.Types, err = l.readTypes(ctx); err != nil {
		return nil, err
	}
	if l.config.Scope == TypesScope {
		return NewSnapshot(parts), nil
	}
	for _, read := range []func(context.Context, *Parts) error{
		l.readSettings, l.readFunctions, l.readOperators, l.readRelations,
	} {
		if err := read(ctx, &parts); err != nil {
			return nil, err
		}
	}
	return NewSnapshot(parts), nil
}

func (l *Loader) readSettings(ctx context.Context, parts *Parts) error {
	names := append([]string{"default_transaction_isolation"}, l.config.Settings...)
	rows, err := l.query(ctx, settingsQuery, strings.Join(names, ","))
	if err != nil {
		return fmt.Errorf("settings: %w", err)
	}
	for _, row := range rows {
		name, value := text(row[0]), text(row[1])
		if strings.EqualFold(name, "default_transaction_isolation") {
			parts.ServerIsolation = value
			continue
		}
		parts.ServerSettings = append(parts.ServerSettings, RoleSetting{Name: name, Value: value})
	}
	rows, err = l.query(ctx, roleSettingsQuery)
	if err != nil {
		return fmt.Errorf("role settings: %w", err)
	}
	for _, row := range rows {
		role, database := text(row[0]), text(row[1])
		for _, assignment := range ParseTextArray(text(row[2])) {
			name, value, found := strings.Cut(assignment, "=")
			if found {
				parts.RoleSettings = append(parts.RoleSettings, RoleSetting{Role: role, Database: database, Name: name, Value: value})
			}
		}
	}
	return nil
}

func (l *Loader) readFunctions(ctx context.Context, parts *Parts) error {
	rows, err := l.query(ctx, functionsQuery)
	if err != nil {
		return fmt.Errorf("functions: %w", err)
	}
	for _, row := range rows {
		parts.Functions = append(parts.Functions, Function{
			OID: oid(row[0]), Schema: text(row[1]), Name: text(row[2]),
			Volatility: Volatility(firstByte(row[3])), Kind: FunctionKind(firstByte(row[4])),
			ReturnType: oid(row[5]), Language: text(row[6]), Body: NormalizeBody(text(row[7])),
			IsQualifiedBody: text(row[8]) == "true",
		})
	}
	return nil
}

func (l *Loader) readOperators(ctx context.Context, parts *Parts) error {
	rows, err := l.query(ctx, operatorsQuery)
	if err != nil {
		return fmt.Errorf("operators: %w", err)
	}
	for _, row := range rows {
		parts.Operators = append(parts.Operators, Operator{Schema: text(row[0]), Name: text(row[1]), FunctionOID: oid(row[2])})
	}
	return nil
}

func (l *Loader) readRelations(ctx context.Context, parts *Parts) error {
	rows, err := l.query(ctx, relationsQuery)
	if err != nil {
		return fmt.Errorf("relations: %w", err)
	}
	indexByOID := map[uint32]int{}
	for _, row := range rows {
		relation := Relation{
			OID: oid(row[0]), Schema: text(row[1]), Name: text(row[2]),
			Kind: RelationKind(firstByte(row[3])), Persistence: Persistence(firstByte(row[4])),
			HasRowSecurity: text(row[5]) == "true", ViewSQL: text(row[6]),
		}
		indexByOID[relation.OID] = len(parts.Relations)
		parts.Relations = append(parts.Relations, relation)
	}
	if rows, err = l.query(ctx, inheritsQuery); err != nil {
		return fmt.Errorf("inheritance: %w", err)
	}
	for _, row := range rows {
		if index, found := indexByOID[oid(row[0])]; found {
			parts.Relations[index].Children = append(parts.Relations[index].Children, oid(row[1]))
		}
	}
	if rows, err = l.query(ctx, publicationQuery, l.config.Publication); err != nil {
		return fmt.Errorf("publication: %w", err)
	}
	if len(rows) == 1 {
		parts.Publication.IsViaRoot = text(rows[0][0]) == "true"
	}
	if rows, err = l.query(ctx, publishedTablesQuery, l.config.Publication); err != nil {
		return fmt.Errorf("published tables: %w", err)
	}
	for _, row := range rows {
		if index, found := indexByOID[oid(row[0])]; found {
			parts.Relations[index].Publication = PublishedInFull
			if text(row[1]) == "true" {
				parts.Relations[index].Publication = PublishedInPart
			}
		}
	}
	if rows, err = l.query(ctx, uniqueKeysQuery); err != nil {
		return fmt.Errorf("unique keys: %w", err)
	}
	for _, row := range rows {
		if index, found := indexByOID[oid(row[0])]; found {
			parts.Relations[index].UniqueKeys = append(parts.Relations[index].UniqueKeys, strings.Split(text(row[1]), ","))
		}
	}
	return nil
}

func (l *Loader) readTypes(ctx context.Context) ([]Type, error) {
	rows, err := l.query(ctx, typesQuery)
	if err != nil {
		return nil, fmt.Errorf("types: %w", err)
	}
	types := make([]Type, 0, len(rows))
	for _, row := range rows {
		types = append(types, Type{
			OID: oid(row[0]), Schema: text(row[1]), Name: text(row[2]),
			IsComposite: text(row[3]) == "true", ElementOID: oid(row[4]),
		})
	}
	return types, nil
}

// FormatType returns format_type(oid, typmod) on this loader's server,
// cached per pair: the text the column-shape allow list is written in.
func (l *Loader) FormatType(ctx context.Context, typeOID uint32, typmod int32) (string, error) {
	key := formatKey{typeOID, typmod}
	l.formatMutex.Lock()
	formatted, found := l.formattedByType[key]
	l.formatMutex.Unlock()
	if found {
		return formatted, nil
	}
	rows, err := l.query(ctx, formatTypeQuery, strconv.FormatUint(uint64(typeOID), 10), strconv.FormatInt(int64(typmod), 10))
	if err != nil {
		return "", fmt.Errorf("catalog: format_type: %w", err)
	}
	if len(rows) != 1 {
		return "", errors.New("catalog: format_type returned no row")
	}
	formatted = text(rows[0][0])
	l.formatMutex.Lock()
	l.formattedByType[key] = formatted
	l.formatMutex.Unlock()
	return formatted, nil
}

// ResolvedColumn identifies a table column on one server.
type ResolvedColumn struct {
	TableOID        uint32
	AttributeNumber uint16
	FormattedType   string
}

// ResolveColumn finds a column by name, for the column-shape allow list.
// isFound is false when the column doesn't exist.
func (l *Loader) ResolveColumn(ctx context.Context, schema, table, column string) (resolved ResolvedColumn, isFound bool, err error) {
	rows, err := l.query(ctx, resolveColumnQuery, schema, table, column)
	if err != nil {
		return ResolvedColumn{}, false, fmt.Errorf("catalog: resolve %s.%s.%s: %w", schema, table, column, err)
	}
	if len(rows) == 0 {
		return ResolvedColumn{}, false, nil
	}
	attributeNumber, _ := strconv.ParseUint(text(rows[0][1]), 10, 16)
	return ResolvedColumn{TableOID: oid(rows[0][0]), AttributeNumber: uint16(attributeNumber), FormattedType: text(rows[0][2])}, true, nil
}

// NormalizeBody turns a LANGUAGE sql function body into statements the
// parser accepts. pg_get_function_sqlbody prints a BEGIN ATOMIC body with
// BEGIN ATOMIC and END around the statements, and a RETURN body as
// RETURN <expression>.
func NormalizeBody(body string) string {
	trimmed := strings.TrimSpace(body)
	upper := strings.ToUpper(trimmed)
	switch {
	case strings.HasPrefix(upper, "BEGIN ATOMIC"):
		inner := strings.TrimSpace(trimmed[len("BEGIN ATOMIC"):])
		if strings.HasSuffix(strings.ToUpper(inner), "END") {
			inner = strings.TrimSpace(inner[:len(inner)-len("END")])
		}
		return inner
	case strings.HasPrefix(upper, "RETURN ") || strings.HasPrefix(upper, "RETURN("):
		return "SELECT " + strings.TrimSpace(trimmed[len("RETURN"):])
	}
	return trimmed
}

// ParseTextArray parses a one-dimensional text array in Postgres's output
// format: {a,b,"c d","e\"f"}. NULL elements are left out.
func ParseTextArray(value string) []string {
	value = strings.TrimSpace(value)
	if len(value) < 2 || value[0] != '{' || value[len(value)-1] != '}' {
		return nil
	}
	body := value[1 : len(value)-1]
	var elements []string
	var current strings.Builder
	isQuoted, wasQuoted, isEscaped := false, false, false
	flush := func() {
		element := current.String()
		if wasQuoted || element != "NULL" {
			elements = append(elements, element)
		}
		current.Reset()
		wasQuoted = false
	}
	for i := 0; i < len(body); i++ {
		character := body[i]
		switch {
		case isEscaped:
			current.WriteByte(character)
			isEscaped = false
		case character == '\\':
			isEscaped = true
		case character == '"':
			isQuoted = !isQuoted
			wasQuoted = true
		case character == ',' && !isQuoted:
			flush()
		default:
			current.WriteByte(character)
		}
	}
	if body != "" {
		flush()
	}
	return elements
}

func text(value []byte) string { return string(value) }

func firstByte(value []byte) byte {
	if len(value) == 0 {
		return 0
	}
	return value[0]
}

func oid(value []byte) uint32 {
	parsed, _ := strconv.ParseUint(string(value), 10, 32)
	return uint32(parsed)
}
