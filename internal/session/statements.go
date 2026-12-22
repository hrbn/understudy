package session

import (
	"github.com/hrbn/understudy/internal/model"
)

// preparedStatement is a named or unnamed statement the server confirmed
// with ParseComplete.
type preparedStatement struct {
	sql       string
	paramOIDs []uint32
	// columns is the cached RowDescription from a Describe of the
	// statement, with every format 0; nil until described.
	columns []model.Column
	isLarge bool
}

// portal is a bound statement the server confirmed with BindComplete.
type portal struct {
	statement     *preparedStatement
	params        [][]byte
	paramFormats  []int16
	resultFormats []int16
	// columns is the RowDescription from a Describe of the portal, whose
	// formats are the real ones; nil until described.
	columns []model.Column
	isLarge bool
	// isSuspended is set once an Execute on the portal ended in
	// PortalSuspended.
	isSuspended bool
}

// statementMaps holds what the server has confirmed. Only the primary-to-
// client loop touches it, so it needs no lock.
type statementMaps struct {
	statementByName map[string]*preparedStatement
	portalByName    map[string]*portal
}

func newStatementMaps() statementMaps {
	return statementMaps{statementByName: map[string]*preparedStatement{}, portalByName: map[string]*portal{}}
}

// commitParse records a statement on ParseComplete. Postgres refuses to
// Parse over an existing named statement, so this only ever replaces the
// unnamed one.
func (m *statementMaps) commitParse(parse *request) {
	m.statementByName[parse.statementName] = &preparedStatement{
		sql: parse.sql, paramOIDs: parse.paramOIDs, isLarge: parse.isLarge,
	}
}

// commitBind records a portal on BindComplete. The portal keeps a pointer
// to its statement as it was at Bind, because closing the statement doesn't
// close the portal.
func (m *statementMaps) commitBind(bind *request) {
	statement := m.statementByName[bind.statementName]
	m.portalByName[bind.portalName] = &portal{
		statement:     statement,
		params:        bind.params,
		paramFormats:  bind.paramFormats,
		resultFormats: bind.resultFormats,
		isLarge:       bind.isLarge || (statement != nil && statement.isLarge),
	}
}

// applyClose removes a statement or portal on CloseComplete.
func (m *statementMaps) applyClose(close *request) {
	if close.target == 'S' {
		delete(m.statementByName, close.statementName)
	} else {
		delete(m.portalByName, close.portalName)
	}
}

// describe caches a RowDescription answering a Describe.
func (m *statementMaps) describe(describe *request, columns []model.Column) {
	if describe.kind == requestDescribeStatement {
		if statement := m.statementByName[describe.statementName]; statement != nil {
			statement.columns = columns
		}
		return
	}
	if bound := m.portalByName[describe.portalName]; bound != nil {
		bound.columns = columns
	}
}

// applyCommandTag follows the tags that drop statements. A named SQL
// DEALLOCATE leaves its entry: the tag doesn't carry the name, a later
// Parse with the name replaces it, and a Bind to it fails on the server.
func (m *statementMaps) applyCommandTag(tag string) {
	switch tag {
	case "DEALLOCATE ALL":
		clear(m.statementByName)
	case "DISCARD ALL":
		clear(m.statementByName)
		clear(m.portalByName)
	}
}

// endTransaction drops every portal: Postgres destroys them when the
// transaction ends.
func (m *statementMaps) endTransaction() { clear(m.portalByName) }

// resultColumns returns the columns an Execute on the portal produces: the
// portal's own description if it was described, otherwise the statement's
// with formats from the Bind's result-format codes, because a Describe of a
// statement always reports format 0.
func (p *portal) resultColumns() []model.Column {
	if p.columns != nil {
		return p.columns
	}
	if p.statement == nil || p.statement.columns == nil {
		return nil
	}
	columns := make([]model.Column, len(p.statement.columns))
	copy(columns, p.statement.columns)
	for i := range columns {
		columns[i].Format = formatFor(p.resultFormats, i)
	}
	return columns
}

// formatFor applies the protocol's format-code rule: no codes means text, one
// code applies to every column, otherwise one code per column.
func formatFor(codes []int16, index int) int16 {
	switch {
	case len(codes) == 0:
		return 0
	case len(codes) == 1:
		return codes[0]
	case index < len(codes):
		return codes[index]
	}
	return 0
}
