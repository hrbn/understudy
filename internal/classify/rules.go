package classify

import (
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"google.golang.org/protobuf/proto"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/outcome"
)

// The rules of the design's Classification section, numbered as there.
// Rules 1 to 5 depend only on the SQL, the search_path, the user and the
// catalog, so their results are cached; rules 6 and 7, and rule 4's check
// of output columns against RowDescription, depend on the record.
const (
	ruleStatementKind = 1
	ruleFunctions     = 2
	ruleRelations     = 3
	ruleDeterminism   = 4
	ruleLimit         = 5
	ruleCount         = 6
)

// maxExpansionDepth is how many levels of views and SQL function bodies the
// classifier expands before it gives up with dependency_limit.
const maxExpansionDepth = 8

// analysis is the cached result of rules 1 to 5 for one statement.
type analysis struct {
	// kind is Eligible when the statement passed rule 1, NotEligible
	// otherwise.
	kind outcome.Kind
	// reasons holds the first reason each rule found, indexed by rule.
	reasons [ruleCount]outcome.Reason
	// canWrite is set when the statement could change data: through a
	// volatile function, a function that doesn't resolve, or a write
	// anywhere in it. It marks the unit dirty.
	canWrite bool
	// outputAggregates lists target-list positions whose value is an
	// aggregate or window call. Rule 4 judges these by their RowDescription
	// type, which only the record has.
	outputAggregates []int
	// readTables are the tables a read depends on, through views and SQL
	// function bodies, with their partitions and inheritance children.
	readTables []uint32
	// writeTargets are the tables a write statement targets directly, with
	// their partitions and inheritance children. They're meaningful only
	// when isWriteKnown is set; otherwise the statement could write any
	// table (DDL, a procedure call, a write through a view or a CTE).
	// Triggers aren't followed.
	writeTargets []uint32
	isWriteKnown bool
}

// ruleConfig holds the config lists the rules read.
type ruleConfig struct {
	deniedViews      map[string]bool
	allowedFunctions map[string]bool
}

// analyzer applies rules 1 to 5 to one statement.
type analyzer struct {
	snapshot *catalog.Snapshot
	config   ruleConfig
	result   analysis
	// expanding holds the views and functions being expanded, to detect
	// cycles.
	expanding map[uint32]bool
	// outputCalls maps each call that is a top-level target's whole value
	// to its position in the target list.
	outputCalls map[*pg_query.FuncCall]int
}

func analyzeStatement(tree *pg_query.Node, snapshot *catalog.Snapshot, path catalog.SearchPath, config ruleConfig) analysis {
	checker := &analyzer{snapshot: snapshot, config: config, expanding: map[uint32]bool{}}
	checker.result.kind = outcome.NotEligible
	switch node := tree.GetNode().(type) {
	case *pg_query.Node_SelectStmt:
		checker.checkStatementKind(tree, node.SelectStmt)
		if checker.result.reasons[ruleStatementKind] != 0 {
			checker.result.canWrite = checker.result.reasons[ruleStatementKind] != outcome.LockingRead
			return checker.result
		}
		checker.result.kind = outcome.Eligible
		checker.outputCalls = outputCalls(node.SelectStmt)
		checker.checkTree(node.SelectStmt, 0, path, node.SelectStmt)
	case *pg_query.Node_CopyStmt:
		checker.flag(ruleStatementKind, outcome.Copy)
		if node.CopyStmt.IsFrom {
			checker.result.reasons[ruleStatementKind] = outcome.NotSelect
		}
		checker.result.canWrite = true
	case *pg_query.Node_DeclareCursorStmt, *pg_query.Node_FetchStmt:
		checker.flag(ruleStatementKind, outcome.Cursor)
		checker.result.canWrite = true
	default:
		checker.flag(ruleStatementKind, outcome.NotSelect)
		checker.result.canWrite = true
		checker.resolveWriteTargets(tree, path)
	}
	return checker.result
}

// resolveWriteTargets fills writeTargets for a statement whose only write
// is to the tables it names: INSERT, UPDATE, DELETE, MERGE and TRUNCATE
// without data-modifying CTEs, and COPY FROM. TRUNCATE ... CASCADE also
// empties every table with a foreign key to one it names, which the
// catalog doesn't list, so it counts as writing every table. A target that isn't in the
// catalog's relations isn't published, so no shadowed read depends on it.
// A target that is a view writes through to tables this doesn't follow.
func (a *analyzer) resolveWriteTargets(tree *pg_query.Node, path catalog.SearchPath) {
	var targets []*pg_query.RangeVar
	var with *pg_query.WithClause
	switch node := tree.GetNode().(type) {
	case *pg_query.Node_InsertStmt:
		targets, with = []*pg_query.RangeVar{node.InsertStmt.Relation}, node.InsertStmt.WithClause
	case *pg_query.Node_UpdateStmt:
		targets, with = []*pg_query.RangeVar{node.UpdateStmt.Relation}, node.UpdateStmt.WithClause
	case *pg_query.Node_DeleteStmt:
		targets, with = []*pg_query.RangeVar{node.DeleteStmt.Relation}, node.DeleteStmt.WithClause
	case *pg_query.Node_MergeStmt:
		targets, with = []*pg_query.RangeVar{node.MergeStmt.Relation}, node.MergeStmt.WithClause
	case *pg_query.Node_TruncateStmt:
		if node.TruncateStmt.Behavior == pg_query.DropBehavior_DROP_CASCADE {
			return
		}
		for _, relation := range node.TruncateStmt.Relations {
			targets = append(targets, relation.GetRangeVar())
		}
	case *pg_query.Node_CopyStmt:
		if node.CopyStmt.IsFrom {
			targets = []*pg_query.RangeVar{node.CopyStmt.Relation}
		}
	}
	if len(targets) == 0 || (with != nil && containsWrite(&pg_query.Node{Node: &pg_query.Node_WithClause{WithClause: with}})) {
		return
	}
	for _, target := range targets {
		if target == nil {
			return
		}
		relation, isFound, isTemporary := a.snapshot.Relation(catalog.Name{Schema: target.Schemaname, Name: target.Relname}, path)
		switch {
		case isTemporary || !isFound:
			continue
		case relation.Kind == catalog.Table || relation.Kind == catalog.PartitionedTable:
			a.result.writeTargets = appendFamily(a.result.writeTargets, a.snapshot, relation.OID)
		default:
			return
		}
	}
	a.result.isWriteKnown = true
}

// appendFamily appends a table and every partition or inheritance child
// under it, so a write to a partition meets a read of its parent and the
// other way round.
func appendFamily(tables []uint32, snapshot *catalog.Snapshot, oid uint32) []uint32 {
	pending := []uint32{oid}
	seen := map[uint32]bool{}
	for len(pending) > 0 && len(seen) < maxFamilySize {
		current := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if seen[current] {
			continue
		}
		seen[current] = true
		tables = append(tables, current)
		if relation, found := snapshot.RelationByOID(current); found {
			pending = append(pending, relation.Children...)
		}
	}
	return tables
}

// maxFamilySize bounds appendFamily, so a corrupt catalog can't loop.
const maxFamilySize = 4096

func (a *analyzer) flag(rule int, reason outcome.Reason) {
	if a.result.reasons[rule] == 0 {
		a.result.reasons[rule] = reason
	}
}

// checkStatementKind is rule 1 for a SELECT: no write anywhere, no locking
// clause and no SELECT INTO.
func (a *analyzer) checkStatementKind(tree *pg_query.Node, top *pg_query.SelectStmt) {
	switch {
	case containsWrite(tree):
		a.flag(ruleStatementKind, outcome.NotSelect)
	case anyMessage(tree, func(message proto.Message) bool { _, isLock := message.(*pg_query.LockingClause); return isLock }):
		a.flag(ruleStatementKind, outcome.LockingRead)
	case top.IntoClause != nil:
		a.flag(ruleStatementKind, outcome.SelectInto)
	}
}

// checkTree applies rules 2 to 5 to every node under root. depth counts
// view and function expansions; top is the statement's top-level SELECT,
// the only place rule 5 allows a LIMIT, and nil inside an expansion.
func (a *analyzer) checkTree(root proto.Message, depth int, path catalog.SearchPath, top *pg_query.SelectStmt) {
	var scopes [][]string
	walk(root, visitor{
		enter: func(message proto.Message) bool {
			switch node := message.(type) {
			case *pg_query.SelectStmt:
				scopes = append(scopes, cteNames(node))
				a.checkSelect(node, node == top, path)
			case *pg_query.RangeVar:
				if node.Schemaname == "" && isInScope(scopes, node.Relname) {
					return true
				}
				a.checkRelation(node, depth, path)
			case *pg_query.FuncCall:
				a.checkCall(node, depth, path)
			case *pg_query.SQLValueFunction:
				if isDeniedSpecialForm(node) {
					a.flag(ruleFunctions, outcome.DeniedFunction)
				}
			case *pg_query.A_Expr:
				a.checkOperator(node, path)
			case *pg_query.TypeCast:
				if isOIDCastOfRegType(node) {
					a.flag(ruleFunctions, outcome.DeniedFunction)
				}
			case *pg_query.A_Const:
				if text, isString := node.Val.(*pg_query.A_Const_Sval); isString && isTimeLiteral(text.Sval.Sval) {
					a.flag(ruleFunctions, outcome.TimeLiteral)
				}
			case *pg_query.ColumnRef:
				if isSystemColumn(node) {
					a.flag(ruleRelations, outcome.SystemColumn)
				}
			case *pg_query.RangeTableSample:
				a.flag(ruleDeterminism, outcome.Tablesample)
			case *pg_query.JsonArrayAgg, *pg_query.JsonObjectAgg:
				a.flag(ruleDeterminism, outcome.NondeterministicAggregate)
			}
			return true
		},
		leave: func(message proto.Message) {
			if _, isSelect := message.(*pg_query.SelectStmt); isSelect {
				scopes = scopes[:len(scopes)-1]
			}
		},
	})
}

func cteNames(statement *pg_query.SelectStmt) []string {
	var names []string
	for _, node := range statement.GetWithClause().GetCtes() {
		if cte := node.GetCommonTableExpr(); cte != nil {
			names = append(names, cte.Ctename)
		}
	}
	return names
}

func isInScope(scopes [][]string, name string) bool {
	for _, scope := range scopes {
		for _, cte := range scope {
			if cte == name {
				return true
			}
		}
	}
	return false
}

// checkSelect applies the parts of rules 4 and 5 that belong to a SELECT:
// DISTINCT ON and LIMIT.
func (a *analyzer) checkSelect(statement *pg_query.SelectStmt, isTop bool, path catalog.SearchPath) {
	for _, node := range statement.DistinctClause {
		// Plain DISTINCT has one empty element; DISTINCT ON lists its
		// expressions.
		if node.GetNode() != nil {
			a.flag(ruleDeterminism, outcome.DistinctOn)
			break
		}
	}
	if !hasLimit(statement) {
		return
	}
	if !isTop || !isUniqueOrder(statement, a.snapshot, path) {
		a.flag(ruleLimit, outcome.LimitNotUnique)
	}
}

// checkRelation is rule 3 for one table reference.
func (a *analyzer) checkRelation(reference *pg_query.RangeVar, depth int, path catalog.SearchPath) {
	relation, isFound, isTemporary := a.snapshot.Relation(catalog.Name{Schema: reference.Schemaname, Name: reference.Relname}, path)
	switch {
	case isTemporary:
		a.flag(ruleRelations, outcome.UnloggedOrTemp)
		return
	case !isFound:
		a.flag(ruleRelations, outcome.RelationNotPublished)
		return
	case catalog.IsSystemSchema(relation.Schema):
		a.flag(ruleRelations, outcome.SystemCatalog)
		return
	}
	switch relation.Kind {
	case catalog.View:
		if a.config.deniedViews[relation.Schema+"."+relation.Name] {
			a.flag(ruleRelations, outcome.DeniedView)
			return
		}
		a.expand(relation.OID, relation.ViewSQL, depth, nil)
	case catalog.MaterializedView:
		a.flag(ruleRelations, outcome.MaterializedView)
	case catalog.Table, catalog.PartitionedTable:
		a.result.readTables = appendFamily(a.result.readTables, a.snapshot, relation.OID)
		switch {
		case relation.Persistence != catalog.Permanent:
			a.flag(ruleRelations, outcome.UnloggedOrTemp)
		case relation.HasRowSecurity:
			a.flag(ruleRelations, outcome.RowSecurity)
		default:
			state := relation.Publication
			if reference.Inh || relation.Kind == catalog.PartitionedTable {
				state = a.snapshot.TablePublication(relation)
			}
			switch state {
			case catalog.NotPublished:
				a.flag(ruleRelations, outcome.RelationNotPublished)
			case catalog.PublishedInPart:
				a.flag(ruleRelations, outcome.PartialPublication)
			}
		}
	default:
		// Sequences, foreign tables and other kinds are never replicated.
		a.flag(ruleRelations, outcome.RelationNotPublished)
	}
}

// expand checks a view definition or SQL function body as part of the
// statement. Names in a qualified body resolve with an empty path; a text
// body uses the caller's.
func (a *analyzer) expand(oid uint32, sql string, depth int, path catalog.SearchPath) {
	if depth+1 > maxExpansionDepth || a.expanding[oid] {
		a.flag(ruleRelations, outcome.DependencyLimit)
		return
	}
	parsed := parseSQL(sql, false)
	if parsed.isRejected {
		a.flag(ruleRelations, outcome.Unparseable)
		return
	}
	a.expanding[oid] = true
	defer delete(a.expanding, oid)
	for _, statement := range parsed.statements {
		if _, isSelect := statement.tree.GetNode().(*pg_query.Node_SelectStmt); !isSelect || containsWrite(statement.tree) {
			// A body that writes behaves as a volatile function.
			a.flag(ruleFunctions, outcome.VolatileFunction)
			a.result.canWrite = true
			continue
		}
		a.checkTree(statement.tree, depth+1, path, nil)
	}
}

// nondeterministicAggregates are the aggregates whose result order isn't
// fixed (rule 4), matched by name prefix to cover their variants.
var nondeterministicAggregates = []string{
	"array_agg", "string_agg", "json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg", "xmlagg",
}

// rankFunctions give tied rows equal results, so they're deterministic.
var rankFunctions = map[string]bool{"rank": true, "dense_rank": true, "percent_rank": true, "cume_dist": true}

// checkCall applies rules 2, 3 and 4 to a function call.
func (a *analyzer) checkCall(call *pg_query.FuncCall, depth int, path catalog.SearchPath) {
	schema, name := functionName(call)
	name = strings.ToLower(name)
	if isDeniedFunction(name, len(call.Args)) {
		a.flag(ruleFunctions, outcome.DeniedFunction)
	}
	overloads := a.snapshot.Functions(catalog.Name{Schema: schema, Name: name}, path)
	a.checkVolatility(overloads)
	for _, overload := range overloads {
		a.checkFunctionBody(overload, depth, path)
	}

	isAggregate := call.Over != nil
	for _, overload := range overloads {
		isAggregate = isAggregate || overload.Kind == catalog.Aggregate || overload.Kind == catalog.Window
	}
	if !isAggregate {
		return
	}
	for _, prefix := range nondeterministicAggregates {
		if strings.HasPrefix(name, prefix) {
			a.flag(ruleDeterminism, outcome.NondeterministicAggregate)
		}
	}
	if rankFunctions[name] {
		return
	}
	if call.Over != nil {
		a.flag(ruleDeterminism, outcome.WindowFunction)
	}
	if position, isOutput := a.outputCalls[call]; isOutput {
		a.result.outputAggregates = append(a.result.outputAggregates, position)
		return
	}
	for _, overload := range overloads {
		if overload.ReturnsFloat() {
			a.flag(ruleDeterminism, outcome.FloatAggregate)
		}
	}
}

// outputCalls finds the function calls that are a top-level target's whole
// value, with their positions. Rule 4 judges an aggregate there by its
// column's type in RowDescription. Positions match columns only for a plain
// SELECT whose target list has no *, so otherwise there are none.
func outputCalls(statement *pg_query.SelectStmt) map[*pg_query.FuncCall]int {
	calls := map[*pg_query.FuncCall]int{}
	if statement.Op != pg_query.SetOperation_SETOP_NONE {
		return calls
	}
	for position, node := range statement.TargetList {
		target := node.GetResTarget()
		if target == nil {
			return map[*pg_query.FuncCall]int{}
		}
		if reference := target.GetVal().GetColumnRef(); reference != nil {
			for _, field := range reference.Fields {
				if field.GetAStar() != nil {
					return map[*pg_query.FuncCall]int{}
				}
			}
		}
		if call := target.GetVal().GetFuncCall(); call != nil {
			calls[call] = position
		}
	}
	return calls
}

// checkVolatility is rule 2's volatility check: every overload must be
// IMMUTABLE or STABLE, and the name must resolve.
func (a *analyzer) checkVolatility(overloads []catalog.Function) {
	if len(overloads) == 0 {
		a.flag(ruleFunctions, outcome.VolatileFunction)
		a.result.canWrite = true
		return
	}
	for _, overload := range overloads {
		if overload.Volatility == catalog.Volatile {
			a.flag(ruleFunctions, outcome.VolatileFunction)
			a.result.canWrite = true
			return
		}
	}
}

// checkFunctionBody is rule 3 for a function: a SQL body is expanded, and a
// STABLE function in another language outside pg_catalog is opaque unless
// allowlisted.
func (a *analyzer) checkFunctionBody(function catalog.Function, depth int, path catalog.SearchPath) {
	if function.Language == "sql" && function.Body != "" {
		bodyPath := path
		if function.IsQualifiedBody {
			bodyPath = nil
		}
		a.expand(function.OID, function.Body, depth, bodyPath)
		return
	}
	if function.Schema == "pg_catalog" || function.Volatility != catalog.Stable {
		return
	}
	if !a.config.allowedFunctions[function.Schema+"."+function.Name] {
		a.flag(ruleRelations, outcome.OpaqueFunction)
	}
}

// checkOperator applies rule 2 to an operator, through the functions that
// implement it.
func (a *analyzer) checkOperator(expression *pg_query.A_Expr, path catalog.SearchPath) {
	switch expression.Kind {
	case pg_query.A_Expr_Kind_AEXPR_OP, pg_query.A_Expr_Kind_AEXPR_OP_ANY, pg_query.A_Expr_Kind_AEXPR_OP_ALL,
		pg_query.A_Expr_Kind_AEXPR_DISTINCT, pg_query.A_Expr_Kind_AEXPR_NOT_DISTINCT, pg_query.A_Expr_Kind_AEXPR_NULLIF,
		pg_query.A_Expr_Kind_AEXPR_IN, pg_query.A_Expr_Kind_AEXPR_LIKE, pg_query.A_Expr_Kind_AEXPR_ILIKE,
		pg_query.A_Expr_Kind_AEXPR_SIMILAR:
	default:
		return
	}
	parts := stringParts(expression.Name)
	if len(parts) == 0 {
		return
	}
	name := catalog.Name{Name: parts[len(parts)-1]}
	if len(parts) > 1 {
		name.Schema = parts[len(parts)-2]
	}
	functions := a.snapshot.OperatorFunctions(name, path)
	a.checkVolatility(functions)
	for _, function := range functions {
		if isDeniedFunction(function.Name, 2) {
			a.flag(ruleFunctions, outcome.DeniedFunction)
		}
	}
}

// systemColumns are the hidden columns whose values differ between
// clusters.
var systemColumns = map[string]bool{"ctid": true, "xmin": true, "xmax": true, "cmin": true, "cmax": true, "tableoid": true}

func isSystemColumn(reference *pg_query.ColumnRef) bool {
	parts := stringParts(reference.Fields)
	return len(parts) > 0 && systemColumns[strings.ToLower(parts[len(parts)-1])]
}
