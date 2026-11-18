package classify

import (
	"strconv"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
)

// effectKind is what a statement can do to the session and transaction
// state, decided from its parse tree alone.
type effectKind uint8

const (
	// effectRead is a SELECT, VALUES, TABLE or read-only WITH. Whether it
	// can change data (a volatile function) depends on the catalog, so the
	// rule cache decides that.
	effectRead effectKind = iota + 1
	// effectSet is SET, SET LOCAL, RESET or SET ... TO DEFAULT.
	effectSet
	// effectIsolation is SET TRANSACTION or SET SESSION CHARACTERISTICS AS
	// TRANSACTION.
	effectIsolation
	effectResetAll
	effectBegin
	effectEnd
	effectSavepoint
	effectDiscardAll
	// effectHarmless changes neither data nor results: SHOW, LISTEN,
	// UNLISTEN, DEALLOCATE, PREPARE and the DISCARD forms other than ALL.
	effectHarmless
	// effectOther is anything else: a write, DDL, EXECUTE, a procedure call.
	// It marks the unit dirty.
	effectOther
)

// statementEffect is a statement's effect on session and transaction
// state.
type statementEffect struct {
	kind effectKind
	// setName is the setting a SET or RESET names, lowercase.
	setName string
	// setValue is the value a SET assigns, as Postgres would store it;
	// isDefault means RESET or SET ... TO DEFAULT.
	setValue  string
	isDefault bool
	isLocal   bool
	// isolation is the isolation level a BEGIN, SET TRANSACTION or SET
	// SESSION CHARACTERISTICS names, lowercase; empty when it names none.
	isolation string
	// isSessionIsolation is set for SET SESSION CHARACTERISTICS, which
	// changes the session default instead of the current transaction.
	isSessionIsolation bool
	// callsSetConfig is set when set_config() appears anywhere.
	callsSetConfig bool
	// createsTemporary is set when the statement creates a temporary
	// object, which a later statement could read in place of a table with
	// the same name.
	createsTemporary bool
}

// parsedStatement is one statement of a parsed SQL text, and the parse
// cache's value. None of it depends on the session.
type parsedStatement struct {
	text        string
	tree        *pg_query.Node
	fingerprint string
	// normalized is the statement with literals masked, for logs and the
	// report; empty if normalization failed or the session has
	// standard_conforming_strings off.
	normalized string
	effect     statementEffect
}

// parsedSQL is the parse of one SQL text: its statements, or the fact that
// the parser rejected it.
type parsedSQL struct {
	statements   []parsedStatement
	isRejected   bool
	isEmptyQuery bool
}

// parseSQL parses a SQL text and splits it into statements.
func parseSQL(sql string, isNonStandardStrings bool) parsedSQL {
	options := pg_query.ParseDefault
	if isNonStandardStrings {
		options |= pg_query.DisableStandardConformingStrings
	}
	result, err := pg_query.Parse(sql, options)
	if err != nil {
		return parsedSQL{isRejected: true}
	}
	if len(result.Stmts) == 0 {
		return parsedSQL{isEmptyQuery: true}
	}
	parsed := parsedSQL{statements: make([]parsedStatement, 0, len(result.Stmts))}
	for _, raw := range result.Stmts {
		text := statementText(sql, raw)
		statement := parsedStatement{text: text, tree: raw.Stmt}
		if fingerprint, err := pg_query.Fingerprint(text, options, pg_query.FingerprintDefault); err == nil {
			statement.fingerprint = fingerprint
		}
		// Normalize always lexes with standard_conforming_strings on, so for
		// a session with it off it could leave part of a backslash-escaped
		// literal unmasked. Such statements keep no normalized text.
		if !isNonStandardStrings {
			if normalized, err := pg_query.Normalize(text); err == nil {
				statement.normalized = maskedText(normalized, keepsStructuralIntegers(raw.Stmt))
			}
		}
		statement.effect = effectOf(raw.Stmt, text)
		parsed.statements = append(parsed.statements, statement)
	}
	return parsed
}

// maskedText returns normalized SQL fit for the report, or "" when it
// can't be trusted. Normalize replaces the constants in expressions, but it
// keeps comments, which can hold anything an application puts there (a
// user's email, a request id), and it leaves the literals of some
// statements alone: COMMENT ON ... IS 'text', COPY ... FROM 'path', a
// column DEFAULT, the body of PREPARE. Comments are removed; a comment
// between two tokens becomes one space, so they stay apart without a double
// space. Text that still holds a string, bit-string or float literal is
// refused. Integer literals are kept only when isIntegerStructural, for the
// type modifiers (numeric(18,2)) and ORDER BY and GROUP BY positions that
// Normalize leaves in place; elsewhere they're refused too. Text that
// doesn't lex is refused.
func maskedText(normalized string, isIntegerStructural bool) string {
	scanned, err := pg_query.Scan(normalized)
	if err != nil {
		return ""
	}
	var stripped []byte
	copied, hasComment := 0, false
	for _, token := range scanned.Tokens {
		switch token.Token {
		case pg_query.Token_SCONST, pg_query.Token_USCONST, pg_query.Token_BCONST, pg_query.Token_XCONST, pg_query.Token_FCONST:
			return ""
		case pg_query.Token_ICONST:
			if !isIntegerStructural {
				return ""
			}
			continue
		case pg_query.Token_C_COMMENT, pg_query.Token_SQL_COMMENT:
		default:
			continue
		}
		start, end := int(token.Start), int(token.End)
		if start < copied || end > len(normalized) {
			return ""
		}
		hasComment = true
		stripped = append(stripped, normalized[copied:start]...)
		isAfterSpace := len(stripped) == 0 || isBlank(stripped[len(stripped)-1])
		switch {
		case isAfterSpace:
			for end < len(normalized) && (normalized[end] == ' ' || normalized[end] == '\t') {
				end++
			}
		case end < len(normalized) && !isBlank(normalized[end]):
			stripped = append(stripped, ' ')
		}
		copied = end
	}
	if !hasComment {
		return normalized
	}
	stripped = append(stripped, normalized[copied:]...)
	return strings.TrimSpace(string(stripped))
}

// keepsStructuralIntegers reports whether the integers Normalize leaves in
// a statement can only be type modifiers and ORDER BY or GROUP BY
// positions: true for SELECT, INSERT, UPDATE, DELETE and MERGE.
func keepsStructuralIntegers(tree *pg_query.Node) bool {
	switch tree.GetNode().(type) {
	case *pg_query.Node_SelectStmt, *pg_query.Node_InsertStmt, *pg_query.Node_UpdateStmt,
		*pg_query.Node_DeleteStmt, *pg_query.Node_MergeStmt:
		return true
	}
	return false
}

func isBlank(character byte) bool {
	return character == ' ' || character == '\t' || character == '\n' || character == '\r'
}

// statementText cuts one statement out of a multi-statement text. A
// stmt_len of 0 means the statement runs to the end of the text.
func statementText(sql string, raw *pg_query.RawStmt) string {
	start := int(raw.StmtLocation)
	if start < 0 || start > len(sql) {
		return sql
	}
	end := len(sql)
	if raw.StmtLen > 0 && start+int(raw.StmtLen) <= len(sql) {
		end = start + int(raw.StmtLen)
	}
	return strings.TrimSpace(sql[start:end])
}

// effectOf decides a statement's effect from its top-level node. text is
// the statement's SQL, which SET needs for the quoting of its arguments.
func effectOf(tree *pg_query.Node, text string) statementEffect {
	effect := statementEffect{
		callsSetConfig:   containsFunctionNamed(tree, "set_config"),
		createsTemporary: createsTemporaryObject(tree),
	}
	switch node := tree.GetNode().(type) {
	case *pg_query.Node_SelectStmt:
		effect.kind = effectRead
		if containsWrite(tree) || node.SelectStmt.IntoClause != nil {
			effect.kind = effectOther
		}
	case *pg_query.Node_VariableSetStmt:
		setEffect(node.VariableSetStmt, text, &effect)
	case *pg_query.Node_TransactionStmt:
		switch node.TransactionStmt.Kind {
		case pg_query.TransactionStmtKind_TRANS_STMT_BEGIN, pg_query.TransactionStmtKind_TRANS_STMT_START:
			effect.kind = effectBegin
			effect.isolation = isolationOption(node.TransactionStmt.Options)
		case pg_query.TransactionStmtKind_TRANS_STMT_COMMIT, pg_query.TransactionStmtKind_TRANS_STMT_ROLLBACK:
			effect.kind = effectEnd
		case pg_query.TransactionStmtKind_TRANS_STMT_SAVEPOINT, pg_query.TransactionStmtKind_TRANS_STMT_RELEASE,
			pg_query.TransactionStmtKind_TRANS_STMT_ROLLBACK_TO:
			effect.kind = effectSavepoint
		default:
			effect.kind = effectOther
		}
	case *pg_query.Node_DiscardStmt:
		effect.kind = effectHarmless
		if node.DiscardStmt.Target == pg_query.DiscardMode_DISCARD_ALL {
			effect.kind = effectDiscardAll
		}
	case *pg_query.Node_VariableShowStmt, *pg_query.Node_ListenStmt, *pg_query.Node_UnlistenStmt,
		*pg_query.Node_DeallocateStmt, *pg_query.Node_PrepareStmt:
		effect.kind = effectHarmless
	default:
		effect.kind = effectOther
	}
	return effect
}

func setEffect(statement *pg_query.VariableSetStmt, text string, effect *statementEffect) {
	effect.setName = strings.ToLower(statement.Name)
	effect.isLocal = statement.IsLocal
	switch statement.Kind {
	case pg_query.VariableSetKind_VAR_SET_VALUE:
		effect.kind = effectSet
		effect.setValue = setValue(effect.setName, statement.Args, text)
	case pg_query.VariableSetKind_VAR_SET_DEFAULT, pg_query.VariableSetKind_VAR_RESET:
		effect.kind = effectSet
		effect.isDefault = true
	case pg_query.VariableSetKind_VAR_RESET_ALL:
		effect.kind = effectResetAll
	case pg_query.VariableSetKind_VAR_SET_MULTI:
		// SET TRANSACTION ... and SET SESSION CHARACTERISTICS AS TRANSACTION.
		effect.kind = effectIsolation
		effect.isolation = isolationOption(statement.Args)
		effect.isSessionIsolation = strings.EqualFold(statement.Name, "SESSION CHARACTERISTICS")
	default:
		// SET ... FROM CURRENT and anything newer: an unknown change.
		effect.kind = effectSet
		effect.setValue = ""
		effect.setName = "\x00unknown"
	}
}

// setValue renders a SET's arguments as Postgres stores them. The parse tree
// keeps neither the quoting nor the difference between an identifier and a
// string literal, so the original text at each argument's location decides:
// a quoted identifier is quoted again in a list setting such as
// search_path, and a string literal is used as written.
func setValue(name string, args []*pg_query.Node, text string) string {
	values := make([]string, 0, len(args))
	isList := name == "search_path"
	for _, arg := range args {
		constant := arg.GetAConst()
		if constant == nil {
			if cast := arg.GetTypeCast(); cast != nil {
				// SET TIME ZONE INTERVAL '...' HOUR TO MINUTE and the like.
				constant = cast.GetArg().GetAConst()
			}
		}
		if constant == nil {
			values = append(values, "")
			continue
		}
		value := constantText(constant)
		location := int(constant.Location)
		isIdentifier := location >= 0 && location < len(text) && text[location] != '\''
		isQuotedIdentifier := location >= 0 && location < len(text) && text[location] == '"'
		if isList && isQuotedIdentifier {
			value = QuoteIdentifier(value)
		} else if isList && isIdentifier && !isPlainIdentifier(value) {
			value = QuoteIdentifier(value)
		}
		values = append(values, value)
	}
	return strings.Join(values, ", ")
}

func constantText(constant *pg_query.A_Const) string {
	switch value := constant.Val.(type) {
	case *pg_query.A_Const_Sval:
		return value.Sval.Sval
	case *pg_query.A_Const_Ival:
		return strconv.FormatInt(int64(value.Ival.Ival), 10)
	case *pg_query.A_Const_Fval:
		return value.Fval.Fval
	case *pg_query.A_Const_Boolval:
		if value.Boolval.Boolval {
			return "on"
		}
		return "off"
	}
	return ""
}

// isPlainIdentifier reports whether an identifier needs no quotes.
func isPlainIdentifier(value string) bool {
	if value == "" {
		return false
	}
	for i := 0; i < len(value); i++ {
		character := value[i]
		isLetter := character >= 'a' && character <= 'z' || character == '_'
		isDigit := character >= '0' && character <= '9' || character == '$'
		if !isLetter && (i == 0 || !isDigit) {
			return false
		}
	}
	return true
}

// QuoteIdentifier quotes an identifier for SQL.
func QuoteIdentifier(identifier string) string {
	return `"` + strings.ReplaceAll(identifier, `"`, `""`) + `"`
}

// isolationOption finds transaction_isolation among BEGIN's or SET
// TRANSACTION's options.
func isolationOption(options []*pg_query.Node) string {
	for _, option := range options {
		element := option.GetDefElem()
		if element == nil || element.Defname != "transaction_isolation" {
			continue
		}
		if constant := element.GetArg().GetAConst(); constant != nil {
			return strings.ToLower(constantText(constant))
		}
	}
	return ""
}
