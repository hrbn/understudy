package catalog

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// The fixture format is a JSON description of a catalog, for the
// classifier's tests (design item 41). Objects refer to each other by name,
// and FromJSON assigns OIDs.
type fixture struct {
	ServerVersionNum int    `json:"server_version_num"`
	Database         string `json:"database"`
	Publication      struct {
		Name      string `json:"name"`
		IsViaRoot bool   `json:"via_root"`
	} `json:"publication"`
	ServerIsolation string            `json:"server_isolation"`
	ServerSettings  map[string]string `json:"server_settings"`
	RoleSettings    []struct {
		Role     string `json:"role"`
		Database string `json:"database"`
		Name     string `json:"name"`
		Value    string `json:"value"`
	} `json:"role_settings"`
	Relations []struct {
		Name        string     `json:"name"`
		Kind        string     `json:"kind"`
		Persistence string     `json:"persistence"`
		RowSecurity bool       `json:"row_security"`
		Published   string     `json:"published"`
		Children    []string   `json:"children"`
		ViewSQL     string     `json:"view_sql"`
		UniqueKeys  [][]string `json:"unique_keys"`
	} `json:"relations"`
	Functions []struct {
		Name       string `json:"name"`
		Volatility string `json:"volatility"`
		Kind       string `json:"kind"`
		Returns    string `json:"returns"`
		Language   string `json:"language"`
		Body       string `json:"body"`
		// Atomic marks a BEGIN ATOMIC body, whose names are qualified.
		Atomic bool `json:"atomic"`
	} `json:"functions"`
	Operators []struct {
		Name     string `json:"name"`
		Function string `json:"function"`
	} `json:"operators"`
	Types []struct {
		Name      string `json:"name"`
		Composite bool   `json:"composite"`
		ElementOf string `json:"element_of"`
	} `json:"types"`
}

// builtinTypeOIDs maps the type names fixtures use for return types to
// their OIDs. Other names get OID 0, which no rule treats specially.
var builtinTypeOIDs = map[string]uint32{
	"bool": 16, "int8": 20, "int2": 21, "int4": 23, "text": 25, "oid": 26,
	"float4": Float4OID, "float8": Float8OID, "numeric": 1700, "date": 1082,
	"timestamp": 1114, "timestamptz": 1184, "interval": 1186, "uuid": 2950,
	"jsonb": 3802, "anyelement": 2283, "record": 2249, "void": 2278,
}

// FromJSON builds a snapshot from the fixture format. Names are
// schema-qualified ("public.accounts"). published is "full", "partial" or
// empty; kind and persistence use the pg_class letters, defaulting to "r"
// and "p"; volatility and kind use the pg_proc letters, defaulting to "i"
// and "f".
func FromJSON(reader io.Reader) (*Snapshot, error) {
	var parsed fixture
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&parsed); err != nil {
		return nil, fmt.Errorf("catalog: fixture: %w", err)
	}
	parts := Parts{
		ID: 1, ServerVersionNum: parsed.ServerVersionNum, Database: parsed.Database,
		Publication:     Publication{Name: parsed.Publication.Name, IsViaRoot: parsed.Publication.IsViaRoot},
		ServerIsolation: parsed.ServerIsolation,
	}
	for name, value := range parsed.ServerSettings {
		parts.ServerSettings = append(parts.ServerSettings, RoleSetting{Name: name, Value: value})
	}
	for _, setting := range parsed.RoleSettings {
		parts.RoleSettings = append(parts.RoleSettings, RoleSetting(setting))
	}

	nextOID := uint32(FirstUserOID)
	assign := func() uint32 { nextOID++; return nextOID }

	relationOIDs := map[string]uint32{}
	for _, relation := range parsed.Relations {
		relationOIDs[relation.Name] = assign()
	}
	for _, relation := range parsed.Relations {
		schema, name, err := splitName(relation.Name)
		if err != nil {
			return nil, err
		}
		built := Relation{
			OID: relationOIDs[relation.Name], Schema: schema, Name: name,
			Kind:           RelationKind(letter(relation.Kind, 'r')),
			Persistence:    Persistence(letter(relation.Persistence, 'p')),
			HasRowSecurity: relation.RowSecurity, ViewSQL: relation.ViewSQL, UniqueKeys: relation.UniqueKeys,
		}
		switch relation.Published {
		case "full":
			built.Publication = PublishedInFull
		case "partial":
			built.Publication = PublishedInPart
		case "":
		default:
			return nil, fmt.Errorf("catalog: fixture: %s: published must be full, partial or empty", relation.Name)
		}
		for _, child := range relation.Children {
			childOID, found := relationOIDs[child]
			if !found {
				return nil, fmt.Errorf("catalog: fixture: %s: unknown child %s", relation.Name, child)
			}
			built.Children = append(built.Children, childOID)
		}
		parts.Relations = append(parts.Relations, built)
	}

	functionOIDs := map[string]uint32{}
	for _, function := range parsed.Functions {
		schema, name, err := splitName(function.Name)
		if err != nil {
			return nil, err
		}
		oid := assign()
		if _, seen := functionOIDs[function.Name]; !seen {
			functionOIDs[function.Name] = oid
		}
		language := function.Language
		if language == "" {
			language = "internal"
		}
		parts.Functions = append(parts.Functions, Function{
			OID: oid, Schema: schema, Name: name,
			Volatility: Volatility(letter(function.Volatility, 'i')),
			Kind:       FunctionKind(letter(function.Kind, 'f')),
			ReturnType: builtinTypeOIDs[function.Returns],
			Language:   language, Body: function.Body, IsQualifiedBody: function.Atomic,
		})
	}
	for _, operator := range parsed.Operators {
		schema, name, err := splitName(operator.Name)
		if err != nil {
			return nil, err
		}
		functionOID, found := functionOIDs[operator.Function]
		if !found {
			return nil, fmt.Errorf("catalog: fixture: operator %s: unknown function %s", operator.Name, operator.Function)
		}
		parts.Operators = append(parts.Operators, Operator{Schema: schema, Name: name, FunctionOID: functionOID})
	}

	typeOIDs := map[string]uint32{}
	for _, userType := range parsed.Types {
		typeOIDs[userType.Name] = assign()
	}
	for _, userType := range parsed.Types {
		schema, name, err := splitName(userType.Name)
		if err != nil {
			return nil, err
		}
		built := Type{OID: typeOIDs[userType.Name], Schema: schema, Name: name, IsComposite: userType.Composite}
		if userType.ElementOf != "" {
			if built.ElementOID = typeOIDs[userType.ElementOf]; built.ElementOID == 0 {
				return nil, fmt.Errorf("catalog: fixture: type %s: unknown element type %s", userType.Name, userType.ElementOf)
			}
		}
		parts.Types = append(parts.Types, built)
	}
	return NewSnapshot(parts), nil
}

func splitName(qualified string) (schema, name string, err error) {
	schema, name, found := strings.Cut(qualified, ".")
	if !found || schema == "" || name == "" {
		return "", "", fmt.Errorf("catalog: fixture: %q isn't schema-qualified", qualified)
	}
	return schema, name, nil
}

func letter(value string, fallback byte) byte {
	if value == "" {
		return fallback
	}
	return value[0]
}
