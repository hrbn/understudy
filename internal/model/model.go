// Package model holds the plain types that cross package lines. It imports
// only the outcome package, so every other package can depend on it.
package model

import "time"

// SQLSTATE is a Postgres error code. The empty value means the statement
// succeeded.
type SQLSTATE string

// Failed reports whether the statement ended in an error.
func (s SQLSTATE) Failed() bool { return s != "" }

// Column describes one result column, from RowDescription or
// pgconn.FieldDescription. Only Name, TypeOID, TypeModifier and Format are
// compared across servers: table OIDs and attribute numbers are local to each
// cluster, and the primary side keeps them only to match the column-shape
// allow list.
type Column struct {
	Name            string
	TableOID        uint32
	AttributeNumber uint16
	TypeOID         uint32
	TypeModifier    int32
	Format          int16
}

// SameShape reports whether two columns have the same name, type, type
// modifier and format.
func (c Column) SameShape(other Column) bool {
	return c.Name == other.Name &&
		c.TypeOID == other.TypeOID &&
		c.TypeModifier == other.TypeModifier &&
		c.Format == other.Format
}

// Hash128 is a 128-bit hash or multiset sum.
type Hash128 struct {
	Hi, Lo uint64
}

// Digest summarizes a result without keeping its rows. The digest package
// computes it.
type Digest struct {
	RowCount  int64
	Raw       Hash128
	Canonical Hash128
	Columns   []Column
}

// Setting is one session setting copied into a shadow job or recheck.
type Setting struct {
	Name  string
	Value string
}

// Query is everything needed to run a statement again on either server.
// ParamOIDs are the primary's type OIDs; only the shadow worker maps them to
// the shadow's.
type Query struct {
	SQL           string
	Params        [][]byte
	ParamFormats  []int16
	ParamOIDs     []uint32
	ResultFormats []int16
	Settings      []Setting
	Shape         string
}

// Result is one execution of a Query. A server-side error sets SQLSTATE and
// leaves Digest empty. Rows holds the rows kept for an example, up to a byte
// limit; Truncated is set when more rows existed.
type Result struct {
	Digest    Digest
	Rows      [][][]byte
	Truncated bool
	SQLSTATE  SQLSTATE
	Duration  time.Duration
	Completed time.Time
}

// Candidate is a first-pass difference waiting for a recheck.
type Candidate struct {
	Query Query
	P0    Result
	S     Result
	Stamp LSN
}
