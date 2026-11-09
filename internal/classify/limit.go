package classify

import (
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"

	"github.com/hrbn/understudy/internal/catalog"
)

// hasLimit reports LIMIT, OFFSET or FETCH FIRST. LIMIT ALL alone limits
// nothing.
func hasLimit(statement *pg_query.SelectStmt) bool {
	if statement.LimitOffset != nil {
		return true
	}
	if statement.LimitCount == nil {
		return false
	}
	constant := statement.LimitCount.GetAConst()
	return constant == nil || !constant.Isnull
}

// isUniqueOrder is rule 5: a top-level LIMIT is allowed only on a
// single-table query whose ORDER BY column references include every column
// of one unique index whose columns are all NOT NULL. The catalog lists only
// valid, non-partial indexes on plain columns, so a partial, expression or
// invalid index never qualifies.
func isUniqueOrder(statement *pg_query.SelectStmt, snapshot *catalog.Snapshot, path catalog.SearchPath) bool {
	if statement.Op != pg_query.SetOperation_SETOP_NONE || len(statement.FromClause) != 1 {
		return false
	}
	reference := statement.FromClause[0].GetRangeVar()
	if reference == nil || (reference.Schemaname == "" && isInScope([][]string{cteNames(statement)}, reference.Relname)) {
		return false
	}
	table, isFound, _ := snapshot.Relation(catalog.Name{Schema: reference.Schemaname, Name: reference.Relname}, path)
	if !isFound || (table.Kind != catalog.Table && table.Kind != catalog.PartitionedTable) {
		return false
	}
	qualifier := reference.Relname
	if alias := reference.GetAlias(); alias != nil && alias.Aliasname != "" {
		qualifier = alias.Aliasname
	}
	ordered := map[string]bool{}
	for _, node := range statement.SortClause {
		column := orderColumn(node.GetSortBy().GetNode().GetColumnRef(), qualifier)
		if column != "" {
			ordered[column] = true
		}
	}
	for _, key := range snapshot.UniqueNotNullKeys(table) {
		isCovered := len(key) > 0
		for _, column := range key {
			isCovered = isCovered && ordered[column]
		}
		if isCovered {
			return true
		}
	}
	return false
}

// orderColumn returns the column an ORDER BY item names, if it's a plain
// reference to the query's table: col or qualifier.col. Anything else, such
// as an expression or a position number, returns "".
func orderColumn(reference *pg_query.ColumnRef, qualifier string) string {
	if reference == nil {
		return ""
	}
	parts := stringParts(reference.Fields)
	if len(parts) != len(reference.Fields) {
		return ""
	}
	switch len(parts) {
	case 1:
		return parts[0]
	case 2:
		if strings.EqualFold(parts[0], qualifier) {
			return parts[1]
		}
	}
	return ""
}
