package classify

import (
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// visitor receives every message in a parse tree. enter returns false to
// skip the message's children; leave runs after them, for scoping.
type visitor struct {
	enter func(message proto.Message) bool
	leave func(message proto.Message)
}

// walk visits every message under root, depth first, through protobuf
// reflection, so no node type can be missed when pg_query adds one.
func walk(root proto.Message, visit visitor) {
	if root == nil {
		return
	}
	reflected := root.ProtoReflect()
	if !reflected.IsValid() {
		return
	}
	walkMessage(reflected, visit)
}

func walkMessage(message protoreflect.Message, visit visitor) {
	value := message.Interface()
	// A Node is only a wrapper around one concrete node; visitors see the
	// concrete node.
	if node, isNode := value.(*pg_query.Node); isNode {
		inner := unwrap(node)
		if inner == nil {
			return
		}
		walkMessage(inner.ProtoReflect(), visit)
		return
	}
	if visit.enter != nil && !visit.enter(value) {
		return
	}
	message.Range(func(field protoreflect.FieldDescriptor, fieldValue protoreflect.Value) bool {
		switch {
		case field.IsList() && field.Message() != nil:
			list := fieldValue.List()
			for i := range list.Len() {
				walkMessage(list.Get(i).Message(), visit)
			}
		case field.Message() != nil && !field.IsMap():
			walkMessage(fieldValue.Message(), visit)
		}
		return true
	})
	if visit.leave != nil {
		visit.leave(value)
	}
}

// unwrap returns the concrete node inside a Node, or nil for an empty one.
func unwrap(node *pg_query.Node) proto.Message {
	if node == nil || node.Node == nil {
		return nil
	}
	reflected := node.ProtoReflect()
	var inner proto.Message
	reflected.Range(func(_ protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		inner = value.Message().Interface()
		return false
	})
	return inner
}

// any reports whether some message under root satisfies match.
func anyMessage(root proto.Message, match func(proto.Message) bool) bool {
	isFound := false
	walk(root, visitor{enter: func(message proto.Message) bool {
		if isFound {
			return false
		}
		if match(message) {
			isFound = true
			return false
		}
		return true
	}})
	return isFound
}

// functionName returns a function call's name, lowercase, and its schema if
// qualified.
func functionName(call *pg_query.FuncCall) (schema, name string) {
	parts := stringParts(call.Funcname)
	switch len(parts) {
	case 0:
		return "", ""
	case 1:
		return "", parts[0]
	}
	return parts[len(parts)-2], parts[len(parts)-1]
}

// stringParts returns the String values of a name list.
func stringParts(nodes []*pg_query.Node) []string {
	parts := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if value := node.GetString_(); value != nil {
			parts = append(parts, value.Sval)
		}
	}
	return parts
}

func containsFunctionNamed(tree *pg_query.Node, name string) bool {
	return anyMessage(tree, func(message proto.Message) bool {
		call, isCall := message.(*pg_query.FuncCall)
		if !isCall {
			return false
		}
		_, called := functionName(call)
		return strings.EqualFold(called, name)
	})
}

// containsWrite reports a data-modifying statement anywhere in the tree,
// such as INSERT inside a WITH.
func containsWrite(tree *pg_query.Node) bool {
	return anyMessage(tree, func(message proto.Message) bool {
		switch message.(type) {
		case *pg_query.InsertStmt, *pg_query.UpdateStmt, *pg_query.DeleteStmt, *pg_query.MergeStmt:
			return true
		}
		return false
	})
}

// createsTemporaryObject reports CREATE TEMP TABLE, CREATE TEMP VIEW,
// CREATE TEMP SEQUENCE, SELECT INTO TEMP and CREATE TEMP TABLE AS.
func createsTemporaryObject(tree *pg_query.Node) bool {
	return anyMessage(tree, func(message proto.Message) bool {
		relation, isRelation := message.(*pg_query.RangeVar)
		if isRelation && relation.Relpersistence == "t" {
			return true
		}
		view, isView := message.(*pg_query.ViewStmt)
		return isView && view.GetView().GetRelpersistence() == "t"
	})
}
