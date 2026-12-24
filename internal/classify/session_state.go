package classify

import (
	"slices"
	"strings"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/model"
)

// settingLists are the config's settings lists, by lowercase name.
type settingLists struct {
	// canonical maps each allowlisted name, lowercase, to its spelling in the
	// allowlist, which is also the order jobs list them in.
	canonical map[string]string
	ordered   []string
	ignored   map[string]bool
}

func newSettingLists(allowlist, ignore []string) settingLists {
	lists := settingLists{canonical: map[string]string{}, ignored: map[string]bool{}}
	for _, name := range allowlist {
		lists.canonical[strings.ToLower(name)] = name
		lists.ordered = append(lists.ordered, name)
	}
	for _, name := range ignore {
		lists.ignored[strings.ToLower(name)] = true
	}
	return lists
}

// startupNamesKept are startup parameters that select the connection or
// are handled elsewhere; they never taint.
var startupNamesKept = map[string]bool{"user": true, "database": true, "options": true, "replication": true}

// Isolation setting names, which go to the transaction tracker.
const (
	defaultIsolationName = "default_transaction_isolation"
	isolationName        = "transaction_isolation"
)

// pendingSetting is a SET of a setting the server reports. The server sends
// the new value in ParameterStatus only before its next ReadyForQuery, so
// statements later in the same message still carry the old one. The SET's
// value applies until the reported value changes.
type pendingSetting struct {
	value         string
	reportedAtSet string
}

// sessionState is everything the classifier keeps about one session. It's
// owned by the classifier worker the session is assigned to.
type sessionState struct {
	id           uint64
	user         string
	database     string
	lastSequence uint64

	isTainted bool

	startupSettings  map[string]string
	trackedSettings  map[string]string
	pendingSettings  map[string]pendingSetting
	startupIsolation string
	// sessionIsolation is set by SET default_transaction_isolation or SET
	// SESSION CHARACTERISTICS; empty when neither ran.
	sessionIsolation string

	unitID uint64
	// hasUnit is false until the first statement, so a unit ID of 0 still
	// starts a unit.
	hasUnit             bool
	isUnitDirty         bool
	isUnitExplicitBlock bool
	unitIsolation       string
	// unitHasUnreportedSet is set when a SET of a setting the server doesn't
	// report ran in the current implicit transaction. If a later statement
	// in it fails, the transaction rolls back and undoes the SET without any
	// message the proxy can see, so the session is tainted.
	unitHasUnreportedSet bool

	// heldReads are the reads in the unit's write-free prefix, held until
	// the unit ends: if the unit writes a table a read depends on, the
	// shadow would usually apply that write before running the read, so the
	// read is skipped with own_write instead.
	heldReads []heldRead
	// unitWrittenTables are the tables the unit's statements wrote, and
	// hasUnitUnknownWrite is set when one could have written any table.
	unitWrittenTables   map[uint32]bool
	hasUnitUnknownWrite bool

	// pending holds the records of the current simple Query until its
	// end-of-Query record, so the split can be checked.
	pending []model.StatementRecord
}

func newSessionState(record model.StatementRecord, lists settingLists) *sessionState {
	state := &sessionState{
		id: record.SessionID, startupSettings: map[string]string{}, trackedSettings: map[string]string{},
		pendingSettings: map[string]pendingSetting{},
	}
	if record.Startup == nil {
		return state
	}
	state.user, _ = record.Startup.Parameter("user")
	state.database, _ = record.Startup.Parameter("database")
	if state.database == "" {
		state.database = state.user
	}
	apply := func(name, value string) {
		lower := strings.ToLower(name)
		switch {
		case startupNamesKept[lower] || strings.HasPrefix(lower, "_pq_"):
		case lower == defaultIsolationName:
			state.startupIsolation = strings.ToLower(value)
		case lists.canonical[lower] != "":
			state.startupSettings[lists.canonical[lower]] = value
		case lists.ignored[lower]:
		default:
			state.isTainted = true
		}
	}
	for _, parameter := range record.Startup.Parameters {
		apply(parameter.Name, parameter.Value)
	}
	for _, option := range record.Startup.Options {
		apply(option.Name, option.Value)
	}
	return state
}

// startUnit begins a new transaction unit when the record is the first of
// one, with the session's default isolation level.
func (s *sessionState) startUnit(record model.StatementRecord, snapshot *catalog.Snapshot) {
	if s.hasUnit && record.UnitID == s.unitID {
		return
	}
	s.hasUnit = true
	s.unitID = record.UnitID
	s.clearUnitWrites()
	s.isUnitDirty = false
	s.isUnitExplicitBlock = false
	s.unitHasUnreportedSet = false
	s.unitIsolation = s.defaultIsolation(snapshot)
}

// defaultIsolation applies the precedence from the design's Transaction
// tracking section: SET default_transaction_isolation or SET SESSION
// CHARACTERISTICS, then startup options, then the catalog's role, database
// and server defaults.
func (s *sessionState) defaultIsolation(snapshot *catalog.Snapshot) string {
	switch {
	case s.sessionIsolation != "":
		return s.sessionIsolation
	case s.startupIsolation != "":
		return s.startupIsolation
	case snapshot != nil:
		return snapshot.DefaultIsolation(s.user, s.database)
	}
	return ""
}

// heldRead is a shadow job for a read in a unit's write-free prefix,
// waiting for the unit to end.
type heldRead struct {
	job    model.Job
	shape  string
	tables []uint32
	cost   int64
}

// isHoldable reports whether a read is in a unit that can still write
// after it: an explicit transaction block, a statement of a simple Query,
// which may be one implicit transaction with the statements after it, or
// an extended-protocol statement that wasn't the last before its unit's
// ReadyForQuery, which pipelined Executes before one Sync are.
func (s *sessionState) isHoldable(record model.StatementRecord) bool {
	return record.StatusBefore == 'T' || s.isUnitExplicitBlock || record.QueryIndex >= 0 || !record.IsLastInUnit
}

// noteWrites records the tables a statement could have written in the
// unit. A failed statement keeps no change: in a block, the failure aborts
// the transaction.
func (s *sessionState) noteWrites(record model.StatementRecord, result statementResult) {
	if record.SQLSTATE.Failed() {
		return
	}
	if result.isUnknown || result.effect == nil {
		s.hasUnitUnknownWrite = true
		return
	}
	switch result.effect.kind {
	case effectRead:
		if result.canWrite {
			s.hasUnitUnknownWrite = true
		}
	case effectOther:
		if !result.isWriteKnown {
			s.hasUnitUnknownWrite = true
			return
		}
		if s.unitWrittenTables == nil {
			s.unitWrittenTables = map[uint32]bool{}
		}
		for _, table := range result.writeTargets {
			s.unitWrittenTables[table] = true
		}
	}
}

// hasWrittenAny reports whether the unit wrote, or could have written, one
// of the tables. A read of no table can't see a write.
func (s *sessionState) hasWrittenAny(tables []uint32) bool {
	if len(tables) == 0 {
		return false
	}
	if s.hasUnitUnknownWrite {
		return true
	}
	for _, table := range tables {
		if s.unitWrittenTables[table] {
			return true
		}
	}
	return false
}

func (s *sessionState) clearUnitWrites() {
	clear(s.unitWrittenTables)
	s.hasUnitUnknownWrite = false
}

// isReadCommitted reports whether the unit's isolation level gives each
// statement its own snapshot. Postgres runs READ UNCOMMITTED as READ
// COMMITTED. An unknown level counts as not READ COMMITTED.
func (s *sessionState) isReadCommitted() bool {
	return s.unitIsolation == "read committed" || s.unitIsolation == "read uncommitted"
}

// settings returns the session's current values of the allowlisted
// settings: catalog defaults, then startup values, then values the session
// set, then the values the server reported, unless a SET of a reported
// setting is pending.
func (s *sessionState) settings(record model.StatementRecord, snapshot *catalog.Snapshot, lists settingLists) map[string]string {
	values := map[string]string{}
	if snapshot != nil {
		for name, value := range snapshot.SettingDefaults(s.user, s.database, lists.ordered) {
			values[name] = value
		}
	}
	for name, value := range s.startupSettings {
		values[name] = value
	}
	for name, value := range s.trackedSettings {
		values[name] = value
	}
	reported := reportedValues(record.Reported, lists)
	for name, value := range reported {
		values[name] = value
	}
	for name, pending := range s.pendingSettings {
		if pending.reportedAtSet == reported[name] {
			values[name] = pending.value
		} else {
			delete(s.pendingSettings, name)
		}
	}
	return values
}

// reportedValues returns the reported ParameterStatus values of allowlisted
// settings, by allowlist spelling.
func reportedValues(reported []model.Setting, lists settingLists) map[string]string {
	values := map[string]string{}
	for _, setting := range reported {
		if canonical := lists.canonical[strings.ToLower(setting.Name)]; canonical != "" {
			values[canonical] = setting.Value
		}
	}
	return values
}

func isReported(record model.StatementRecord, name string) bool {
	return slices.ContainsFunc(record.Reported, func(setting model.Setting) bool {
		return strings.EqualFold(setting.Name, name)
	})
}

// jobSettings turns the current values into a job's settings snapshot, in
// allowlist order, with "$user" in search_path replaced by the session's
// user: the shadow and recheck roles would resolve it to their own names.
func (s *sessionState) jobSettings(values map[string]string, lists settingLists) []model.Setting {
	settings := make([]model.Setting, 0, len(values))
	for _, name := range lists.ordered {
		value, found := values[name]
		if !found {
			continue
		}
		if strings.EqualFold(name, "search_path") {
			value = replaceUser(value, s.user)
		}
		settings = append(settings, model.Setting{Name: name, Value: value})
	}
	return settings
}

// replaceUser replaces the $user element of a search_path value.
func replaceUser(searchPath, user string) string {
	parts := strings.Split(searchPath, ",")
	for i, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == `"$user"` || trimmed == "$user" {
			parts[i] = strings.Replace(part, trimmed, QuoteIdentifier(user), 1)
		}
	}
	return strings.Join(parts, ",")
}

// searchPath returns the path the statement's names resolve with.
func (s *sessionState) searchPath(values map[string]string) catalog.SearchPath {
	value, found := values["search_path"]
	if !found {
		for name, candidate := range values {
			if strings.EqualFold(name, "search_path") {
				value, found = candidate, true
			}
		}
	}
	if !found {
		value = `"$user", public`
	}
	return catalog.ParseSearchPath(value, s.user)
}

// statementResult is what the classifier learned about a statement that
// matters for the session's state.
type statementResult struct {
	effect *statementEffect
	// canWrite is the rule cache's verdict for a read; ignored otherwise.
	canWrite bool
	// isUnknown is set when the statement's SQL couldn't be parsed or
	// matched, so it might have done anything.
	isUnknown bool
	// readTables, writeTargets and isWriteKnown come from the rule
	// analysis (see analysis).
	readTables   []uint32
	writeTargets []uint32
	isWriteKnown bool
}

// applyStatement updates the session and unit after a statement, from its
// effect. State changes apply only when the statement succeeded; a
// statement that might write marks the unit dirty either way.
func (s *sessionState) applyStatement(record model.StatementRecord, result statementResult, lists settingLists) {
	hasFailed := record.SQLSTATE.Failed()
	if hasFailed && s.unitHasUnreportedSet && !s.isUnitExplicitBlock && record.StatusBefore != 'T' {
		s.isTainted = true
	}
	if result.isUnknown || result.effect == nil {
		s.isUnitDirty = true
		return
	}
	effect := result.effect
	if effect.callsSetConfig || effect.createsTemporary {
		s.isTainted = true
	}
	switch effect.kind {
	case effectRead:
		if result.canWrite {
			s.isUnitDirty = true
		}
		return
	case effectSavepoint, effectOther:
		s.isUnitDirty = true
		return
	case effectHarmless:
		return
	}
	if hasFailed {
		return
	}
	isInBlock := record.StatusBefore == 'T' || s.isUnitExplicitBlock
	switch effect.kind {
	case effectBegin:
		s.isUnitExplicitBlock = true
		if effect.isolation != "" {
			s.unitIsolation = effect.isolation
		}
	case effectEnd:
		clear(s.pendingSettings)
	case effectIsolation:
		switch {
		case !effect.isSessionIsolation:
			if effect.isolation != "" {
				s.unitIsolation = effect.isolation
			}
		case isInBlock:
			s.isTainted = true
		default:
			s.sessionIsolation = effect.isolation
		}
	case effectResetAll:
		s.isTainted = true
	case effectDiscardAll:
		clear(s.trackedSettings)
		clear(s.pendingSettings)
		s.sessionIsolation = ""
		s.isTainted = false
	case effectSet:
		s.applySet(record, effect, isInBlock, lists)
	}
}

// applySet is the settings tracker's rule for one SET or RESET.
func (s *sessionState) applySet(record model.StatementRecord, effect *statementEffect, isInBlock bool, lists settingLists) {
	name := effect.setName
	switch {
	case name == isolationName:
		if !effect.isDefault && effect.setValue != "" {
			s.unitIsolation = strings.ToLower(effect.setValue)
		}
		return
	case name == defaultIsolationName:
		switch {
		case effect.isLocal:
		case isInBlock:
			s.isTainted = true
		case effect.isDefault:
			s.sessionIsolation = ""
		default:
			s.sessionIsolation = strings.ToLower(effect.setValue)
		}
		return
	case lists.ignored[name]:
		return
	}
	canonical := lists.canonical[name]
	switch {
	case canonical == "" && effect.isLocal:
		// An unlisted SET LOCAL can't outlive the unit.
		s.isUnitDirty = true
	case canonical == "":
		s.isTainted = true
	case effect.isLocal:
		s.isUnitDirty = true
	case isReported(record, canonical):
		reported := reportedValues(record.Reported, lists)[canonical]
		if effect.isDefault {
			// The default comes back in ParameterStatus; until then the old
			// value can't be trusted.
			s.isUnitDirty = true
			return
		}
		s.pendingSettings[canonical] = pendingSetting{value: effect.setValue, reportedAtSet: reported}
	case isInBlock:
		s.isTainted = true
	default:
		s.unitHasUnreportedSet = true
		if effect.isDefault {
			delete(s.trackedSettings, canonical)
			return
		}
		s.trackedSettings[canonical] = effect.setValue
	}
}

// applyStub updates the state after a session stub (too_large or
// large_message), which has no SQL: only the command tag is known.
func (s *sessionState) applyStub(record model.StatementRecord) {
	tag := strings.ToUpper(record.CommandTag)
	if !strings.HasPrefix(tag, "SELECT") {
		s.isUnitDirty = true
		s.hasUnitUnknownWrite = true
	}
	if strings.HasPrefix(tag, "SET") || strings.HasPrefix(tag, "RESET") || strings.HasPrefix(tag, "DISCARD") {
		s.isTainted = true
	}
}
