// Package catalog keeps a snapshot of each server's catalog for the
// classifier and the shadow dispatcher: functions, operators, relations and
// their publication state, views and SQL function bodies, unique keys,
// user-defined types and the defaults that decide a session's settings and
// isolation level. A Loader refreshes each snapshot on an interval.
package catalog

import (
	"strings"
)

// Volatility is pg_proc.provolatile.
type Volatility byte

// Volatility values, from least to most volatile.
const (
	Immutable Volatility = 'i'
	Stable    Volatility = 's'
	Volatile  Volatility = 'v'
)

// rank orders volatilities so the most volatile overload can be found.
func (v Volatility) rank() int {
	switch v {
	case Immutable:
		return 0
	case Stable:
		return 1
	}
	return 2
}

// FunctionKind is pg_proc.prokind.
type FunctionKind byte

// Function kinds.
const (
	PlainFunction FunctionKind = 'f'
	Aggregate     FunctionKind = 'a'
	Window        FunctionKind = 'w'
	Procedure     FunctionKind = 'p'
)

// Float type OIDs, for rule 4's float aggregate check.
const (
	Float4OID uint32 = 700
	Float8OID uint32 = 701
)

// Function is one pg_proc row.
type Function struct {
	OID        uint32
	Schema     string
	Name       string
	Volatility Volatility
	Kind       FunctionKind
	ReturnType uint32
	Language   string
	// Body is the SQL of a LANGUAGE sql function, as statements the parser
	// accepts: a BEGIN ATOMIC body without BEGIN ATOMIC and END, and a
	// RETURN body as a SELECT. It's empty for other languages.
	Body string
	// IsQualifiedBody is set when Postgres printed the body from its parse
	// tree (BEGIN ATOMIC and RETURN bodies). The loader reads with an empty
	// search_path, so every name in such a body is schema-qualified. A body
	// kept as text (prosrc) resolves names with the caller's search_path.
	IsQualifiedBody bool
}

// ReturnsFloat reports whether the function returns float4 or float8.
func (f Function) ReturnsFloat() bool {
	return f.ReturnType == Float4OID || f.ReturnType == Float8OID
}

// Operator is one pg_operator row with its implementing function.
type Operator struct {
	Schema      string
	Name        string
	FunctionOID uint32
}

// RelationKind is pg_class.relkind.
type RelationKind byte

// Relation kinds the classifier distinguishes.
const (
	Table             RelationKind = 'r'
	View              RelationKind = 'v'
	MaterializedView  RelationKind = 'm'
	PartitionedTable  RelationKind = 'p'
	ForeignTable      RelationKind = 'f'
	Sequence          RelationKind = 'S'
	CompositeTypeKind RelationKind = 'c'
)

// Persistence is pg_class.relpersistence.
type Persistence byte

// Persistence values.
const (
	Permanent Persistence = 'p'
	Unlogged  Persistence = 'u'
	Temporary Persistence = 't'
)

// PublicationState says whether a table is in the subscription's
// publication.
type PublicationState uint8

// Publication states.
const (
	NotPublished PublicationState = iota
	// PublishedInFull means listed with no row filter and every column.
	PublishedInFull
	// PublishedInPart means listed with a row filter or a column list
	// narrower than the table.
	PublishedInPart
)

// Relation is one pg_class row of a kind the classifier looks at.
type Relation struct {
	OID            uint32
	Schema         string
	Name           string
	Kind           RelationKind
	Persistence    Persistence
	HasRowSecurity bool
	Publication    PublicationState
	// Children are the direct children from pg_inherits: partitions and
	// inheritance children.
	Children []uint32
	// ViewSQL is pg_get_viewdef's text for a view. The loader reads with an
	// empty search_path, so every name in it is schema-qualified.
	ViewSQL string
	// UniqueKeys are the column sets of the valid, non-partial unique
	// indexes on plain columns whose columns are all NOT NULL.
	UniqueKeys [][]string
}

// Type is a user-defined type (OID 16384 or above).
type Type struct {
	OID    uint32
	Schema string
	Name   string
	// IsComposite is set for composite types, including table row types.
	IsComposite bool
	// ElementOID is set for array types.
	ElementOID uint32
}

// QualifiedName is the type's name as schema.name, which the shadow
// dispatcher uses to map OIDs between servers.
func (t Type) QualifiedName() string { return t.Schema + "." + t.Name }

// RoleSetting is one setting from pg_db_role_setting. An empty Role applies
// to every role, and an empty Database to every database.
type RoleSetting struct {
	Role     string
	Database string
	Name     string
	Value    string
}

// Publication is the subscription's publication.
type Publication struct {
	Name string
	// IsViaRoot is pubviaroot: partition changes are published as changes of
	// the partitioned table, which is then listed in place of its partitions.
	IsViaRoot bool
}

// Snapshot is one server's catalog at one point in time. It's never
// changed after the loader builds it, so readers need no lock.
type Snapshot struct {
	// ID changes with every refresh, so cached classification results from
	// an older snapshot stop matching.
	ID               uint64
	ServerVersionNum int
	Database         string
	Publication      Publication
	// ServerIsolation is default_transaction_isolation as the server sets
	// it, before role and database overrides; empty when unknown.
	ServerIsolation string
	// ServerSettings are the server's values of the allowlisted settings,
	// before role and database overrides.
	ServerSettings []RoleSetting
	RoleSettings   []RoleSetting

	functionsByName map[string][]Function
	functionsByOID  map[uint32]Function
	operatorsByName map[string][]Operator
	relationsByName map[string]Relation
	relationsByOID  map[uint32]Relation
	temporaryNames  map[string]bool
	typesByOID      map[uint32]Type
	typesByName     map[string]Type
}

// Parts are the rows a snapshot is built from, by the loader or by
// FromJSON.
type Parts struct {
	ID               uint64
	ServerVersionNum int
	Database         string
	Publication      Publication
	ServerIsolation  string
	ServerSettings   []RoleSetting
	RoleSettings     []RoleSetting
	Functions        []Function
	Operators        []Operator
	Relations        []Relation
	Types            []Type
}

// NewSnapshot indexes the parts.
func NewSnapshot(parts Parts) *Snapshot {
	snapshot := &Snapshot{
		ID: parts.ID, ServerVersionNum: parts.ServerVersionNum, Database: parts.Database,
		Publication: parts.Publication, ServerIsolation: parts.ServerIsolation,
		ServerSettings: parts.ServerSettings, RoleSettings: parts.RoleSettings,
		functionsByName: map[string][]Function{}, functionsByOID: map[uint32]Function{},
		operatorsByName: map[string][]Operator{},
		relationsByName: map[string]Relation{}, relationsByOID: map[uint32]Relation{},
		temporaryNames: map[string]bool{},
		typesByOID:     map[uint32]Type{}, typesByName: map[string]Type{},
	}
	for _, function := range parts.Functions {
		key := qualify(function.Schema, function.Name)
		snapshot.functionsByName[key] = append(snapshot.functionsByName[key], function)
		snapshot.functionsByOID[function.OID] = function
	}
	for _, operator := range parts.Operators {
		key := qualify(operator.Schema, operator.Name)
		snapshot.operatorsByName[key] = append(snapshot.operatorsByName[key], operator)
	}
	for _, relation := range parts.Relations {
		snapshot.relationsByName[qualify(relation.Schema, relation.Name)] = relation
		snapshot.relationsByOID[relation.OID] = relation
		if relation.Persistence == Temporary {
			snapshot.temporaryNames[relation.Name] = true
		}
	}
	for _, userType := range parts.Types {
		snapshot.typesByOID[userType.OID] = userType
		snapshot.typesByName[userType.QualifiedName()] = userType
	}
	return snapshot
}

func qualify(schema, name string) string { return schema + "." + name }

// IsSystemSchema reports whether a schema holds system objects.
func IsSystemSchema(schema string) bool {
	return schema == "pg_catalog" || schema == "information_schema" || schema == "pg_toast" ||
		strings.HasPrefix(schema, "pg_toast_temp_")
}

// SearchPath is a parsed search_path: schema names in order, with "$user"
// already replaced by the session's user.
type SearchPath []string

// ParseSearchPath splits a search_path value and replaces "$user" with
// user.
func ParseSearchPath(value, user string) SearchPath {
	var schemas SearchPath
	for part := range strings.SplitSeq(value, ",") {
		schema := strings.TrimSpace(part)
		if len(schema) >= 2 && schema[0] == '"' && schema[len(schema)-1] == '"' {
			schema = strings.ReplaceAll(schema[1:len(schema)-1], `""`, `"`)
		} else {
			schema = strings.ToLower(schema)
		}
		if schema == "$user" {
			schema = user
		}
		if schema != "" {
			schemas = append(schemas, schema)
		}
	}
	return schemas
}

// withCatalog returns the schemas name lookup searches: pg_catalog first,
// unless the path names it explicitly, as Postgres does.
func (p SearchPath) withCatalog() []string {
	for _, schema := range p {
		if schema == "pg_catalog" {
			return p
		}
	}
	return append([]string{"pg_catalog"}, p...)
}

// Name is a possibly schema-qualified object name from a parse tree.
type Name struct {
	Schema string
	Name   string
}

// Functions returns every overload a function name can resolve to: in its
// schema if qualified, otherwise in pg_catalog and every schema on the path.
// The classifier doesn't type arguments, so it treats a call as any of
// these.
func (s *Snapshot) Functions(name Name, path SearchPath) []Function {
	if name.Schema != "" {
		return s.functionsByName[qualify(name.Schema, name.Name)]
	}
	var overloads []Function
	for _, schema := range path.withCatalog() {
		overloads = append(overloads, s.functionsByName[qualify(schema, name.Name)]...)
	}
	return overloads
}

// FunctionVolatility returns the most volatile overload's volatility, and
// false if the name resolves to no function.
func (s *Snapshot) FunctionVolatility(name Name, path SearchPath) (Volatility, bool) {
	overloads := s.Functions(name, path)
	if len(overloads) == 0 {
		return Volatile, false
	}
	most := overloads[0].Volatility
	for _, overload := range overloads[1:] {
		if overload.Volatility.rank() > most.rank() {
			most = overload.Volatility
		}
	}
	return most, true
}

// FunctionByOID returns a function by OID.
func (s *Snapshot) FunctionByOID(oid uint32) (Function, bool) {
	function, found := s.functionsByOID[oid]
	return function, found
}

// OperatorFunctions returns the implementing function of every operator
// the name can resolve to. Operators without a known function are left out;
// the caller treats an empty result as unresolved.
func (s *Snapshot) OperatorFunctions(name Name, path SearchPath) []Function {
	var operators []Operator
	if name.Schema != "" {
		operators = s.operatorsByName[qualify(name.Schema, name.Name)]
	} else {
		for _, schema := range path.withCatalog() {
			operators = append(operators, s.operatorsByName[qualify(schema, name.Name)]...)
		}
	}
	var functions []Function
	for _, operator := range operators {
		if function, found := s.functionsByOID[operator.FunctionOID]; found {
			functions = append(functions, function)
		}
	}
	return functions
}

// Relation resolves a relation name. An unqualified name is looked up in
// the path's schemas in order (pg_catalog first unless listed). isTemporary
// is set when the name could be a temporary table: a temporary relation with
// that name exists, and temporary tables are searched before the path.
func (s *Snapshot) Relation(name Name, path SearchPath) (relation Relation, isFound, isTemporary bool) {
	if name.Schema != "" {
		if strings.HasPrefix(name.Schema, "pg_temp") {
			return Relation{}, false, true
		}
		relation, isFound = s.relationsByName[qualify(name.Schema, name.Name)]
		return relation, isFound, false
	}
	if s.temporaryNames[name.Name] {
		return Relation{}, false, true
	}
	for _, schema := range path.withCatalog() {
		if relation, isFound = s.relationsByName[qualify(schema, name.Name)]; isFound {
			return relation, true, false
		}
	}
	return Relation{}, false, false
}

// RelationByOID returns a relation by OID.
func (s *Snapshot) RelationByOID(oid uint32) (Relation, bool) {
	relation, found := s.relationsByOID[oid]
	return relation, found
}

// maxInheritanceDepth bounds the walk over children, so a corrupt catalog
// can't loop.
const maxInheritanceDepth = 32

// TablePublication returns a table's publication state counting all its
// children, as rule 3 requires: every child must be published, unless a
// partitioned table is published through its root. A partitioned table
// published leaf by leaf isn't listed itself; it holds no rows, so it counts
// as published when all its partitions are.
func (s *Snapshot) TablePublication(table Relation) PublicationState {
	return s.tablePublication(table, 0)
}

func (s *Snapshot) tablePublication(table Relation, depth int) PublicationState {
	if depth > maxInheritanceDepth {
		return NotPublished
	}
	if table.Publication == PublishedInPart {
		return PublishedInPart
	}
	if table.Kind == PartitionedTable && s.Publication.IsViaRoot && table.Publication == PublishedInFull {
		return PublishedInFull
	}
	if table.Kind != PartitionedTable && table.Publication != PublishedInFull {
		return NotPublished
	}
	state := PublishedInFull
	for _, childOID := range table.Children {
		child, found := s.relationsByOID[childOID]
		if !found {
			return NotPublished
		}
		switch s.tablePublication(child, depth+1) {
		case NotPublished:
			return NotPublished
		case PublishedInPart:
			state = PublishedInPart
		}
	}
	return state
}

// UniqueNotNullKeys returns the column sets that identify a row of the
// table: valid, non-partial unique indexes on plain NOT NULL columns.
func (s *Snapshot) UniqueNotNullKeys(table Relation) [][]string {
	return table.UniqueKeys
}

// TypeName returns a user-defined type's qualified name.
func (s *Snapshot) TypeName(oid uint32) (string, bool) {
	userType, found := s.typesByOID[oid]
	return userType.QualifiedName(), found
}

// TypeOID returns the OID of a user-defined type by qualified name.
func (s *Snapshot) TypeOID(qualifiedName string) (uint32, bool) {
	userType, found := s.typesByName[qualifiedName]
	return userType.OID, found
}

// UserType returns a user-defined type by OID.
func (s *Snapshot) UserType(oid uint32) (Type, bool) {
	userType, found := s.typesByOID[oid]
	return userType, found
}

// FirstUserOID is the first OID assigned to user objects.
const FirstUserOID = 16384

// IsCustomCompositeOrArray reports whether a type is a user-defined
// composite type or an array of a user-defined type, whose binary form
// carries OIDs that differ between servers (rule 7).
func (s *Snapshot) IsCustomCompositeOrArray(oid uint32) bool {
	userType, found := s.typesByOID[oid]
	if !found {
		return false
	}
	return userType.IsComposite || userType.ElementOID >= FirstUserOID
}

// SettingDefaults returns the defaults the server applies to a new session
// of role in database, for the named settings: the server value, then ALTER
// ROLE ALL, the database's, the role's, and the role's in that database,
// each overriding the one before, as Postgres orders them.
func (s *Snapshot) SettingDefaults(role, database string, names []string) map[string]string {
	wanted := map[string]string{}
	for _, name := range names {
		wanted[strings.ToLower(name)] = name
	}
	defaults := map[string]string{}
	apply := func(settings []RoleSetting, matches func(RoleSetting) bool) {
		for _, setting := range settings {
			if canonical, found := wanted[strings.ToLower(setting.Name)]; found && matches(setting) {
				defaults[canonical] = setting.Value
			}
		}
	}
	apply(s.ServerSettings, func(RoleSetting) bool { return true })
	apply(s.RoleSettings, func(setting RoleSetting) bool { return setting.Role == "" && setting.Database == "" })
	apply(s.RoleSettings, func(setting RoleSetting) bool { return setting.Role == "" && setting.Database == database })
	apply(s.RoleSettings, func(setting RoleSetting) bool { return setting.Role == role && setting.Database == "" })
	apply(s.RoleSettings, func(setting RoleSetting) bool { return setting.Role == role && setting.Database == database })
	return defaults
}

// DefaultIsolation returns the default_transaction_isolation a new session
// of role in database starts with, or "" when the server value is unknown
// and no override applies.
func (s *Snapshot) DefaultIsolation(role, database string) string {
	isolation := s.ServerIsolation
	const name = "default_transaction_isolation"
	if value, found := s.SettingDefaults(role, database, []string{name})[name]; found {
		isolation = value
	}
	return strings.ToLower(isolation)
}
