// Package model holds the plain types that cross package lines. It imports
// only the outcome package, so every other package can depend on it.
package model

import (
	"time"

	"github.com/hrbn/understudy/internal/outcome"
)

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

// RecordKind says what a StatementRecord describes.
type RecordKind uint8

const (
	// RecordStatement is one completed statement.
	RecordStatement RecordKind = iota + 1
	// RecordQueryEnd closes a simple Query message. StatementCount holds the
	// number of statements in it that produced a result.
	RecordQueryEnd
	// RecordSessionEnd is the last record of a session.
	RecordSessionEnd
)

// StatementRecord is what the session reports about one statement. The
// session parses no SQL: the classifier derives shape, eligibility, settings
// and isolation from these fields (design items 26 and 36a).
type StatementRecord struct {
	Kind      RecordKind
	SessionID uint64
	// Sequence numbers every record of a session, from 1, so a dropped record
	// shows up as a skipped number.
	Sequence uint64
	// UnitID identifies the transaction unit; UnitPosition counts statements
	// in it from 1.
	UnitID       uint64
	UnitPosition int
	// QueryIndex is the statement's index in its simple Query message, from
	// 0, or -1 for the extended protocol.
	QueryIndex int

	SQL           string
	Params        [][]byte
	ParamFormats  []int16
	ParamOIDs     []uint32
	ResultFormats []int16
	Columns       []Column
	// Startup is the session's startup message, shared by all its records.
	Startup *StartupInfo
	// Reported holds the ParameterStatus values seen so far. The slice is
	// shared between records and never changed.
	Reported []Setting
	// IsFunctionCall marks a FunctionCall message, which has no SQL text.
	IsFunctionCall bool

	// StatusBefore is the ReadyForQuery status before the statement: 'I',
	// 'T' or 'E'.
	StatusBefore byte
	// IsLastInUnit is set on an extended-protocol statement followed
	// directly by a ReadyForQuery with status I, so its unit ended with it.
	// Several Executes before one Sync from idle are one implicit
	// transaction, and all but the last have it unset.
	IsLastInUnit bool
	// RowLimit is the Execute row limit, 0 for none. IsPortalSuspended is
	// set when this or an earlier Execute on the portal ended in
	// PortalSuspended.
	RowLimit          int32
	IsPortalSuspended bool
	CommandTag        string

	Digest          Digest
	SQLSTATE        SQLSTATE
	PrimaryDuration time.Duration
	// Completed is when the primary's response to the statement ended. The
	// gate stamps the job with the first WAL sample that started after it.
	Completed time.Time
	// Reason is set when the session decided the outcome itself
	// (large_message or too_large); the record is then a stub.
	Reason outcome.Reason
	// StatementCount is set on RecordQueryEnd.
	StatementCount int
	// Size is the bytes of SQL and parameters the record holds.
	Size int
}

// StartupInfo is what the frontend learned from the client's startup
// message.
type StartupInfo struct {
	// Parameters are the startup parameters, without _pq_ options.
	Parameters []Setting
	// Options are the name=value pairs parsed from the options parameter.
	Options []Setting
	// ProtocolMinor is the minor version the client asked for.
	ProtocolMinor uint16
	// IsDirectTLS is set when the client used direct TLS negotiation.
	IsDirectTLS bool
}

// Parameter returns a startup parameter's value.
func (s StartupInfo) Parameter(name string) (string, bool) {
	for _, parameter := range s.Parameters {
		if parameter.Name == name {
			return parameter.Value, true
		}
	}
	return "", false
}
