package classify

import (
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"google.golang.org/protobuf/proto"
)

// deniedFunctions are stable functions whose results differ between
// databases or over time (rule 2), plus volatile ones listed for a clearer
// reason. They're denied in any schema.
var deniedFunctions = map[string]bool{
	"now": true, "current_timestamp": true, "statement_timestamp": true, "clock_timestamp": true,
	"timeofday": true, "transaction_timestamp": true, "random": true, "random_normal": true,
	"gen_random_uuid": true, "uuidv4": true, "uuidv7": true,
	"txid_current": true, "txid_current_if_assigned": true, "pg_current_xact_id": true,
	"pg_current_xact_id_if_assigned": true, "pg_backend_pid": true, "version": true,
	"current_setting": true, "currval": true, "lastval": true, "nextval": true, "setval": true,
	"set_config": true,
	// Role and database identity.
	"current_user": true, "session_user": true, "current_role": true, "system_user": true, "user": true,
	"current_schema": true, "current_schemas": true, "current_database": true, "current_catalog": true,
	// Server identity and uptime.
	"inet_server_addr": true, "inet_server_port": true, "inet_client_addr": true, "inet_client_port": true,
	"pg_postmaster_start_time": true, "pg_conf_load_time": true,
	// Privilege checks and snapshots.
	"pg_has_role": true, "pg_current_snapshot": true, "txid_current_snapshot": true,
}

// deniedPrefixes deny every function whose name starts with one of them.
var deniedPrefixes = []string{"pg_advisory", "dblink", "pg_sleep"}

// isDeniedFunction applies the deny-list to a call's name and argument
// count. age() with one argument compares with the current date.
func isDeniedFunction(name string, argumentCount int) bool {
	name = strings.ToLower(name)
	if deniedFunctions[name] {
		return true
	}
	for _, prefix := range deniedPrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	if strings.HasPrefix(name, "has_") && strings.HasSuffix(name, "_privilege") {
		return true
	}
	return name == "age" && argumentCount == 1
}

// isDeniedSpecialForm reports the SQL special forms that the parser keeps
// as SQLValueFunction nodes. Postgres 16 and later parse SYSTEM_USER and
// some others as calls to pg_catalog functions with SQL syntax, which the
// name check catches.
func isDeniedSpecialForm(function *pg_query.SQLValueFunction) bool {
	return function.Op != pg_query.SQLValueFunctionOp_SQLVALUE_FUNCTION_OP_UNDEFINED
}

// regTypes are the OID alias types. Casting one to oid gives a number that
// differs between clusters.
var regTypes = map[string]bool{
	"regclass": true, "regtype": true, "regproc": true, "regprocedure": true, "regoper": true,
	"regoperator": true, "regnamespace": true, "regrole": true, "regconfig": true,
	"regdictionary": true, "regcollation": true,
}

// isOIDCastOfRegType reports a cast to oid (or an integer type) of a value
// cast to an OID alias type, such as 'accounts'::regclass::oid.
func isOIDCastOfRegType(cast *pg_query.TypeCast) bool {
	target := typeName(cast.GetTypeName())
	if target != "oid" && target != "int4" && target != "int8" && target != "bigint" && target != "integer" {
		return false
	}
	inner := cast.GetArg().GetTypeCast()
	return inner != nil && regTypes[typeName(inner.GetTypeName())]
}

// typeName returns a type name's last part, lowercase.
func typeName(name *pg_query.TypeName) string {
	parts := stringParts(name.GetNames())
	if len(parts) == 0 {
		return ""
	}
	return strings.ToLower(parts[len(parts)-1])
}

// isTimeLiteral reports the date and time input strings that mean the
// current time.
func isTimeLiteral(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "now", "today", "tomorrow", "yesterday":
		return true
	}
	return false
}

// containsTimeLiteral reports a time literal as a string constant anywhere
// in the tree.
func containsTimeLiteral(tree proto.Message) bool {
	return anyMessage(tree, func(message proto.Message) bool {
		constant, isConstant := message.(*pg_query.A_Const)
		if !isConstant {
			return false
		}
		text, isString := constant.Val.(*pg_query.A_Const_Sval)
		return isString && isTimeLiteral(text.Sval.Sval)
	})
}

// Date and time type OIDs, for parameters that carry a time literal.
var dateTimeTypeOIDs = map[uint32]bool{1082: true, 1083: true, 1114: true, 1184: true, 1266: true}

// hasTimeLiteralParameter reports a text-format parameter whose value is a
// time literal and whose type is a date or time type, or unspecified (OID
// 0), because the server may infer one.
func hasTimeLiteralParameter(params [][]byte, formats []int16, typeOIDs []uint32) bool {
	for i, value := range params {
		if value == nil || parameterFormat(formats, i) != 0 {
			continue
		}
		var typeOID uint32
		if i < len(typeOIDs) {
			typeOID = typeOIDs[i]
		}
		if (typeOID == 0 || dateTimeTypeOIDs[typeOID]) && isTimeLiteral(string(value)) {
			return true
		}
	}
	return false
}

// parameterFormat applies the protocol's format-code rule: no codes means
// text, one code applies to all, otherwise one per parameter.
func parameterFormat(formats []int16, index int) int16 {
	switch len(formats) {
	case 0:
		return 0
	case 1:
		return formats[0]
	}
	if index < len(formats) {
		return formats[index]
	}
	return 0
}
