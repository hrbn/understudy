package session

import (
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
)

// recordEmitter numbers records, applies the size limit, sends them to the
// classifier and does the session's share of statement accounting. Only the
// primary-to-client loop uses it, except sessionEnd, which runs after both
// loops have ended.
type recordEmitter struct {
	sessionID      uint64
	startup        *model.StartupInfo
	maxRecordBytes int
	records        model.RecordSink
	outcomes       model.OutcomeSink
	primaryTime    model.PrimaryTimeObserver
	sequence       uint64
}

// statement emits one completed statement. The caller fills the statement's
// own fields; this adds the session fields, the unit position and the
// reported settings.
func (e *recordEmitter) statement(record model.StatementRecord, unit unitPosition, reported []model.Setting) {
	record.Kind = model.RecordStatement
	record.UnitID = unit.unitID
	record.UnitPosition = unit.position
	record.StatusBefore = unit.statusBefore
	record.Reported = reported
	record.Size = recordSize(record)
	if record.Size > e.maxRecordBytes && record.Reason == 0 {
		record = model.StatementRecord{
			Kind:            model.RecordStatement,
			UnitID:          record.UnitID,
			UnitPosition:    record.UnitPosition,
			QueryIndex:      record.QueryIndex,
			StatusBefore:    record.StatusBefore,
			CommandTag:      record.CommandTag,
			SQLSTATE:        record.SQLSTATE,
			PrimaryDuration: record.PrimaryDuration,
			Completed:       record.Completed,
			Reason:          outcome.TooLarge,
		}
	}
	if record.Reason == outcome.LargeMessage {
		// A large_message stub keeps no SQL or parameters either.
		record.SQL, record.Params, record.ParamFormats, record.ParamOIDs = "", nil, nil, nil
		record.Size = 0
	}
	e.outcomes.Seen()
	e.primaryTime.ObservePrimary(record.PrimaryDuration)
	if !e.send(record) {
		e.outcomes.Outcome("", outcome.Unknown, outcome.ClassifierBacklog.Outcome(), outcome.ClassifierBacklog)
	}
}

// queryEnd closes a simple Query message.
func (e *recordEmitter) queryEnd(statementCount int) {
	e.send(model.StatementRecord{Kind: model.RecordQueryEnd, StatementCount: statementCount, QueryIndex: -1})
}

// passThroughStatement counts a statement completed after the session
// switched to pass-through. No record is sent.
func (e *recordEmitter) passThroughStatement() {
	e.outcomes.Seen()
	e.outcomes.Outcome("", outcome.Unknown, outcome.ProtocolDesync.Outcome(), outcome.ProtocolDesync)
}

// sessionEnd builds the end-of-session record, for RecordSink.SendFinal.
func (e *recordEmitter) sessionEnd() model.StatementRecord {
	e.sequence++
	return model.StatementRecord{
		Kind: model.RecordSessionEnd, SessionID: e.sessionID, Sequence: e.sequence,
		Startup: e.startup, QueryIndex: -1,
	}
}

func (e *recordEmitter) send(record model.StatementRecord) bool {
	e.sequence++
	record.SessionID = e.sessionID
	record.Sequence = e.sequence
	record.Startup = e.startup
	return e.records.Send(record)
}

// recordSize counts the SQL and parameter bytes a record holds, which is
// what session.max_record_bytes bounds.
func recordSize(record model.StatementRecord) int {
	size := len(record.SQL)
	for _, value := range record.Params {
		size += len(value)
	}
	return size
}
