package session

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/digest"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/wire"
)

// phase is where the session is in its startup.
type phase uint8

const (
	phaseAuthentication phase = iota // until AuthenticationOk
	phaseStartup                     // until the first ReadyForQuery
	phaseReady
)

// resultProgress is the statement result being received. Only the primary-
// to-client loop touches it, so the DataRow path needs no lock.
type resultProgress struct {
	isActive  bool
	isLarge   bool
	columns   []model.Column
	startedAt time.Time
}

// observer is the session state machine (design, Inspection). It watches the
// messages the relay loops forward and never changes what they forward. A
// message it can't match, or a panic, switches it to pass-through: the
// session keeps relaying and only counts statements.
type observer struct {
	logger  *slog.Logger
	emitter recordEmitter
	hasher  *digest.Hasher
	now     func() time.Time
	// panics counts recovered panics, for tests and the fuzzer.
	panics atomic.Int64

	// mu guards the fields both loops use.
	mu              sync.Mutex
	phase           phase
	queue           pendingQueue
	isDiscarding    bool
	isPassThrough   bool
	lastStatus      byte
	unansweredSyncs int
	hasUnsynced     bool

	// The primary-to-client loop's own state.
	statements  statementMaps
	transaction transactionTracker
	settings    settingsTracker
	result      resultProgress
	// lastFinish is when the primary last finished a piece of work: a
	// statement's completion, error or suspension, or a ReadyForQuery.
	lastFinish time.Time
	dataRow    pgproto3.DataRow
	// deferred is the last extended-protocol statement, whose record waits
	// for the next backend message to learn whether it ended its unit.
	deferred *deferredStatement
}

// deferredStatement is a completed statement's record and what the emitter
// needs with it, taken when the statement completed.
type deferredStatement struct {
	record   model.StatementRecord
	unit     unitPosition
	reported []model.Setting
}

func newObserver(logger *slog.Logger, emitter recordEmitter, canonicalMaxValueBytes int) *observer {
	return &observer{
		logger:     logger,
		emitter:    emitter,
		hasher:     digest.Acquire(canonicalMaxValueBytes),
		now:        time.Now,
		statements: newStatementMaps(),
	}
}

// release returns the hasher to its pool. Call it once both loops have
// ended.
func (o *observer) release() { o.hasher.Release() }

// isIdle reports whether a drain may close the session: the last
// ReadyForQuery was I and nothing the client sent is unanswered.
func (o *observer) isIdle() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.lastStatus != 'I' {
		return false
	}
	if o.isPassThrough {
		return o.unansweredSyncs == 0 && !o.hasUnsynced
	}
	return o.queue.len() == 0 && !o.isDiscarding
}

// passThrough reports whether the observer has stopped observing.
func (o *observer) passThrough() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.isPassThrough
}

// observeFrontend runs on the client-to-primary loop before the message is
// forwarded, so its pending entry is queued before any reply can arrive.
func (o *observer) observeFrontend(message wire.Message) {
	defer o.recoverPanic("frontend", message.Type)
	o.mu.Lock()
	defer o.mu.Unlock()
	o.countFrontend(message.Type)
	if o.isPassThrough {
		return
	}
	pending, err := o.decodeFrontend(message)
	if err != nil {
		o.switchToPassThrough(err.Error(), message.Type)
		return
	}
	if pending == nil {
		return
	}
	if o.isDiscarding {
		// After an error the server skips everything up to the next Sync.
		if pending.kind != requestSync {
			return
		}
		o.isDiscarding = false
	}
	if o.queue.len() >= maxPendingRequests {
		o.switchToPassThrough("pending queue full", message.Type)
		return
	}
	o.queue.push(pending)
}

// countFrontend keeps the counts drain uses once the queue is gone.
func (o *observer) countFrontend(messageType byte) {
	switch messageType {
	case 'S':
		o.unansweredSyncs++
		o.hasUnsynced = false
	case 'Q', 'F':
		o.unansweredSyncs++
	case 'P', 'B', 'D', 'E', 'C':
		o.hasUnsynced = true
	}
}

func (o *observer) decodeFrontend(message wire.Message) (*request, error) {
	body := message.Body()
	sentAt := o.now()
	if message.IsLarge {
		return decodeLargeFrontend(message.Type, body, sentAt)
	}
	switch message.Type {
	case 'P':
		var parse pgproto3.Parse
		if err := parse.Decode(body); err != nil {
			return nil, err
		}
		return &request{
			kind: requestParse, sentAt: sentAt, statementName: parse.Name,
			sql: parse.Query, paramOIDs: slices.Clone(parse.ParameterOIDs),
		}, nil
	case 'B':
		var bind pgproto3.Bind
		if err := bind.Decode(body); err != nil {
			return nil, err
		}
		return &request{
			kind: requestBind, sentAt: sentAt,
			portalName: bind.DestinationPortal, statementName: bind.PreparedStatement,
			params:        copyValues(bind.Parameters),
			paramFormats:  slices.Clone(bind.ParameterFormatCodes),
			resultFormats: slices.Clone(bind.ResultFormatCodes),
		}, nil
	case 'D':
		var describe pgproto3.Describe
		if err := describe.Decode(body); err != nil {
			return nil, err
		}
		if describe.ObjectType == 'S' {
			return &request{kind: requestDescribeStatement, sentAt: sentAt, statementName: describe.Name}, nil
		}
		return &request{kind: requestDescribePortal, sentAt: sentAt, portalName: describe.Name}, nil
	case 'E':
		var execute pgproto3.Execute
		if err := execute.Decode(body); err != nil {
			return nil, err
		}
		return &request{kind: requestExecute, sentAt: sentAt, portalName: execute.Portal, rowLimit: int32(execute.MaxRows)}, nil //nolint:gosec // G115: MaxRows is an int32 on the wire.
	case 'C':
		var closeMessage pgproto3.Close
		if err := closeMessage.Decode(body); err != nil {
			return nil, err
		}
		if closeMessage.ObjectType == 'S' {
			return &request{kind: requestClose, sentAt: sentAt, target: 'S', statementName: closeMessage.Name}, nil
		}
		return &request{kind: requestClose, sentAt: sentAt, target: 'P', portalName: closeMessage.Name}, nil
	case 'S':
		return &request{kind: requestSync, sentAt: sentAt}, nil
	case 'Q':
		var query pgproto3.Query
		if err := query.Decode(body); err != nil {
			return nil, err
		}
		return &request{kind: requestQuery, sentAt: sentAt, sql: query.String}, nil
	case 'F':
		return &request{kind: requestFunctionCall, sentAt: sentAt}, nil
	case 'c', 'f':
		return &request{kind: requestCopyEnd, sentAt: sentAt}, nil
	}
	// Flush, CopyData, Terminate and authentication responses expect no
	// reply of their own.
	return nil, nil
}

// decodeLargeFrontend reads what it can from a large message's prefix:
// statement and portal names are at the start of Parse and Bind.
func decodeLargeFrontend(messageType byte, prefix []byte, sentAt time.Time) (*request, error) {
	switch messageType {
	case 'P':
		name, _, ok := cutString(prefix)
		if !ok {
			return nil, fmt.Errorf("large Parse name past the prefix")
		}
		return &request{kind: requestParse, sentAt: sentAt, statementName: name, isLarge: true}, nil
	case 'B':
		portalName, rest, ok := cutString(prefix)
		statementName, _, hasStatement := cutString(rest)
		if !ok || !hasStatement {
			return nil, fmt.Errorf("large Bind names past the prefix")
		}
		return &request{kind: requestBind, sentAt: sentAt, portalName: portalName, statementName: statementName, isLarge: true}, nil
	case 'Q':
		return &request{kind: requestQuery, sentAt: sentAt, isLarge: true}, nil
	case 'F':
		return &request{kind: requestFunctionCall, sentAt: sentAt, isLarge: true}, nil
	case 'd', 'p':
		return nil, nil
	}
	return nil, fmt.Errorf("large frontend message")
}

// observeBackend runs on the primary-to-client loop after the message was
// written to the client's buffer.
func (o *observer) observeBackend(message wire.Message) {
	defer o.recoverPanic("backend", message.Type)
	if message.Type == 'D' && !message.IsLarge && o.result.isActive {
		// The common case, and the only per-row work: no lock, because the
		// result is this loop's own state.
		if !o.result.isLarge {
			if err := o.dataRow.Decode(message.Body()); err != nil {
				o.result.isLarge = true
				return
			}
			o.hasher.Row(o.dataRow.Values)
		}
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if message.Type == 'Z' && message.BodyLength == 1 {
		o.lastStatus = message.Body()[0]
		o.unansweredSyncs = max(0, o.unansweredSyncs-1)
	}
	if o.isPassThrough {
		o.flushDeferred(message.Type == 'Z' && o.lastStatus == 'I')
		o.result = resultProgress{}
		o.countPassThrough(message)
		return
	}
	switch o.phase {
	case phaseAuthentication:
		body := message.Body()
		if message.Type == 'R' && len(body) >= 4 && binary.BigEndian.Uint32(body[:4]) == 0 {
			o.phase = phaseStartup
		}
	case phaseStartup:
		o.observeStartup(message)
	case phaseReady:
		if message.IsLarge {
			o.observeLargeBackend(message)
		} else {
			o.observeReady(message)
		}
		if isFinish(message.Type) {
			o.lastFinish = o.now()
		}
	}
}

func (o *observer) observeStartup(message wire.Message) {
	switch message.Type {
	case 'S':
		o.reportParameter(message.Body())
	case 'Z':
		if message.BodyLength == 1 {
			o.transaction.ready(message.Body()[0])
		}
		o.phase = phaseReady
		o.lastFinish = o.now()
	}
}

func (o *observer) observeReady(message wire.Message) {
	body := message.Body()
	switch message.Type {
	case 'S':
		o.reportParameter(body)
	case 'N', 'A':
	case 'E':
		o.observeError(body)
	case 'Z':
		if len(body) != 1 {
			o.switchToPassThrough("malformed ReadyForQuery", message.Type)
			return
		}
		o.observeReadyForQuery(body[0])
	case '1':
		if parse := o.expect(message.Type, requestParse); parse != nil {
			o.statements.commitParse(parse)
			o.queue.pop()
		}
	case '2':
		if bind := o.expect(message.Type, requestBind); bind != nil {
			o.statements.commitBind(bind)
			o.queue.pop()
		}
	case '3':
		if closeRequest := o.expect(message.Type, requestClose); closeRequest != nil {
			o.statements.applyClose(closeRequest)
			o.queue.pop()
		}
	case 't':
		head := o.head()
		if head == nil || head.kind != requestDescribeStatement || head.hasFirstReply {
			o.switchToPassThrough("unexpected ParameterDescription", message.Type)
			return
		}
		head.hasFirstReply = true
	case 'T':
		o.observeRowDescription(body)
	case 'n':
		head := o.head()
		isDescribeReply := head != nil &&
			(head.kind == requestDescribePortal || (head.kind == requestDescribeStatement && head.hasFirstReply))
		if !isDescribeReply {
			o.switchToPassThrough("unexpected NoData", message.Type)
			return
		}
		o.queue.pop()
	case 'D':
		o.observeFirstDataRow(body)
	case 'C':
		var complete pgproto3.CommandComplete
		if err := complete.Decode(body); err != nil {
			o.switchToPassThrough("undecodable CommandComplete", message.Type)
			return
		}
		o.observeCompletion(message.Type, string(complete.CommandTag), false)
	case 'I':
		o.observeCompletion(message.Type, "", false)
	case 's':
		o.observeCompletion(message.Type, "", true)
	case 'G', 'H':
		head := o.head()
		if head == nil || (head.kind != requestExecute && head.kind != requestQuery) {
			o.switchToPassThrough("unexpected COPY response", message.Type)
			return
		}
		if message.Type == 'G' {
			head.copy = copyIn
		} else {
			head.copy = copyOut
		}
		if head.kind == requestExecute && !o.result.isActive {
			o.beginResult(head, nil)
		}
	case 'd', 'c':
		if head := o.head(); head == nil || head.copy != copyOut {
			o.switchToPassThrough("unexpected COPY data", message.Type)
		}
	case 'V':
		head := o.head()
		if head == nil || head.kind != requestFunctionCall || head.hasFirstReply {
			o.switchToPassThrough("unexpected FunctionCallResponse", message.Type)
			return
		}
		head.hasFirstReply = true
		o.emitFunctionCall(head, "")
	default:
		// CopyBothResponse can't happen (replication is refused), and
		// nothing else is valid after startup.
		o.switchToPassThrough("unexpected message", message.Type)
	}
}

func (o *observer) observeLargeBackend(message wire.Message) {
	switch message.Type {
	case 'D':
		head := o.head()
		if !o.result.isActive {
			if head == nil || head.kind != requestExecute {
				o.switchToPassThrough("unexpected large DataRow", message.Type)
				return
			}
			o.beginResult(head, o.portalColumns(head))
		}
		o.result.isLarge = true
	case 'd', 'N', 'A':
	default:
		o.switchToPassThrough("large backend message", message.Type)
	}
}

func (o *observer) observeRowDescription(body []byte) {
	var description pgproto3.RowDescription
	if err := description.Decode(body); err != nil {
		o.switchToPassThrough("undecodable RowDescription", 'T')
		return
	}
	columns := make([]model.Column, len(description.Fields))
	for i, field := range description.Fields {
		columns[i] = model.Column{
			Name: string(field.Name), TableOID: field.TableOID, AttributeNumber: field.TableAttributeNumber,
			TypeOID: field.DataTypeOID, TypeModifier: field.TypeModifier, Format: field.Format,
		}
	}
	head := o.head()
	switch {
	case head == nil:
	case head.kind == requestDescribeStatement && head.hasFirstReply, head.kind == requestDescribePortal:
		o.statements.describe(head, columns)
		o.queue.pop()
		return
	case head.kind == requestQuery && !head.hasFailed:
		o.beginResult(head, columns)
		return
	}
	o.switchToPassThrough("unexpected RowDescription", 'T')
}

// observeFirstDataRow handles a DataRow that starts an Execute's result.
func (o *observer) observeFirstDataRow(body []byte) {
	head := o.head()
	if head == nil || head.kind != requestExecute {
		o.switchToPassThrough("unexpected DataRow", 'D')
		return
	}
	o.beginResult(head, o.portalColumns(head))
	if err := o.dataRow.Decode(body); err != nil {
		o.result.isLarge = true
		return
	}
	o.hasher.Row(o.dataRow.Values)
}

func (o *observer) observeCompletion(messageType byte, tag string, isSuspended bool) {
	head := o.head()
	if head == nil {
		o.switchToPassThrough("completion without a request", messageType)
		return
	}
	if head.copy == copyIn {
		o.queue.finishCopyIn()
	}
	switch {
	case head.kind == requestExecute:
		o.completeExecute(head, tag, "", isSuspended)
		o.queue.pop()
	case head.kind == requestQuery && !isSuspended && !head.hasFailed:
		o.completeQueryStatement(head, tag, "")
		head.copy = copyNone
	default:
		o.switchToPassThrough("unexpected completion", messageType)
		return
	}
	o.statements.applyCommandTag(tag)
}

func (o *observer) observeError(body []byte) {
	var errorResponse pgproto3.ErrorResponse
	if err := errorResponse.Decode(body); err != nil {
		o.switchToPassThrough("undecodable ErrorResponse", 'E')
		return
	}
	if isFatal(errorResponse) {
		// The server closes the connection after it; it answers no request.
		return
	}
	code := errorResponse.Code
	head := o.head()
	if head == nil {
		o.switchToPassThrough("ErrorResponse without a request", 'E')
		return
	}
	if head.copy == copyIn {
		o.queue.finishCopyIn()
	}
	switch head.kind {
	case requestQuery:
		// The error ends the Query's remaining statements; ReadyForQuery
		// follows.
		if !head.hasFailed {
			o.completeQueryStatement(head, "", code)
			head.hasFailed = true
		}
	case requestFunctionCall:
		if !head.hasFirstReply {
			head.hasFirstReply = true
			o.emitFunctionCall(head, code)
		}
	case requestSync:
		// The implicit COMMIT at Sync failed; ReadyForQuery follows.
	case requestExecute:
		o.completeExecute(head, "", code, false)
		o.queue.pop()
		o.enterDiscard()
	default:
		// A failed Parse, Bind, Describe or Close is never committed.
		o.queue.pop()
		o.enterDiscard()
	}
}

// enterDiscard skips what the server skips after an error in the extended
// protocol: everything up to the next Sync. Executes skipped this way never
// ran, so they produce no record and aren't counted.
func (o *observer) enterDiscard() {
	_, hasSync := o.queue.discardUntilSync()
	o.isDiscarding = !hasSync
	o.result = resultProgress{}
}

func (o *observer) observeReadyForQuery(status byte) {
	o.flushDeferred(status == 'I')
	head := o.head()
	if head == nil || (head.kind != requestSync && head.kind != requestQuery && head.kind != requestFunctionCall) {
		o.switchToPassThrough("unexpected ReadyForQuery", 'Z')
		return
	}
	o.queue.pop()
	if head.kind == requestQuery {
		o.emitter.queryEnd(head.statementsDone)
	}
	o.transaction.ready(status)
	if status == 'I' {
		o.statements.endTransaction()
	}
	o.result = resultProgress{}
}

// head returns the request the next backend message answers.
func (o *observer) head() *request {
	o.queue.dropStaleCopyEnds()
	return o.queue.head()
}

func (o *observer) expect(messageType byte, kind requestKind) *request {
	head := o.head()
	if head == nil || head.kind != kind {
		o.switchToPassThrough("expected a reply to "+kind.String(), messageType)
		return nil
	}
	return head
}

func (o *observer) portalColumns(execute *request) []model.Column {
	if bound := o.statements.portalByName[execute.portalName]; bound != nil {
		return bound.resultColumns()
	}
	return nil
}

func (o *observer) beginResult(head *request, columns []model.Column) {
	o.result = resultProgress{isActive: true, columns: columns, startedAt: o.statementStart(head)}
	o.hasher.Begin(columns)
}

// statementStart estimates when the server started a statement: when its
// request was sent, or when the server last finished something, whichever
// is later. Other replies don't count: the server buffers ParseComplete,
// BindComplete and RowDescription until a Sync or a full buffer, so they
// arrive with the rows, after the work. In a pipeline flushed at once, the
// first statement gets the batch's server time and the rest about none, so
// the sum is right even though the split isn't.
func (o *observer) statementStart(head *request) time.Time {
	if o.lastFinish.After(head.sentAt) {
		return o.lastFinish
	}
	return head.sentAt
}

// isFinish reports whether a backend message ends a piece of server work:
// CommandComplete, EmptyQueryResponse, ErrorResponse, PortalSuspended or
// ReadyForQuery.
func isFinish(messageType byte) bool {
	switch messageType {
	case 'C', 'I', 'E', 's', 'Z':
		return true
	}
	return false
}

// finishResult fills the result fields of a record and resets the result.
func (o *observer) finishResult(record *model.StatementRecord, head *request) {
	started := o.statementStart(head)
	if o.result.isActive {
		started = o.result.startedAt
		record.Columns = o.result.columns
		record.Digest = o.hasher.End()
		if o.result.isLarge {
			record.Reason = outcome.LargeMessage
		}
	}
	record.Completed = o.now()
	record.PrimaryDuration = record.Completed.Sub(started)
	o.result = resultProgress{}
}

func (o *observer) completeExecute(head *request, tag, code string, isSuspended bool) {
	record := model.StatementRecord{QueryIndex: -1, CommandTag: tag, SQLSTATE: model.SQLSTATE(code), RowLimit: head.rowLimit}
	bound := o.statements.portalByName[head.portalName]
	if bound == nil {
		// An Execute on a SQL cursor (DECLARE makes a portal the protocol
		// never bound) or on a portal from before pass-through.
		record.Reason = outcome.Cursor
	} else {
		if bound.statement != nil {
			record.SQL = bound.statement.sql
			record.ParamOIDs = bound.statement.paramOIDs
		}
		record.Params, record.ParamFormats, record.ResultFormats = bound.params, bound.paramFormats, bound.resultFormats
		if isSuspended {
			bound.isSuspended = true
		}
		record.IsPortalSuspended = bound.isSuspended
		if bound.isLarge {
			record.Reason = outcome.LargeMessage
		}
		// A result with no rows sends no DataRow, so it starts here, from
		// the portal's description. A portal described with NoData has no
		// columns and returns no result.
		if !o.result.isActive && code == "" {
			if columns := bound.resultColumns(); columns != nil {
				o.beginResult(head, columns)
			}
		}
	}
	o.finishResult(&record, head)
	o.emitStatement(record)
}

func (o *observer) completeQueryStatement(head *request, tag, code string) {
	record := model.StatementRecord{QueryIndex: head.statementsDone, SQL: head.sql, CommandTag: tag, SQLSTATE: model.SQLSTATE(code)}
	if head.isLarge {
		record.Reason = outcome.LargeMessage
	}
	o.finishResult(&record, head)
	head.statementsDone++
	o.emitStatement(record)
}

func (o *observer) emitFunctionCall(head *request, code string) {
	record := model.StatementRecord{QueryIndex: -1, IsFunctionCall: true, SQLSTATE: model.SQLSTATE(code)}
	if head.isLarge {
		record.Reason = outcome.LargeMessage
	}
	o.finishResult(&record, head)
	o.emitStatement(record)
}

// emitStatement sends a completed statement's record. A simple Query's
// statements go at once, since the Query's end closes their unit. An
// extended-protocol statement's record is deferred to the next statement
// or ReadyForQuery, which tells whether it was the last in its unit.
func (o *observer) emitStatement(record model.StatementRecord) {
	o.flushDeferred(false)
	unit, reported := o.transaction.nextStatement(), o.settings.snapshot()
	if record.QueryIndex >= 0 {
		o.emitter.statement(record, unit, reported)
		return
	}
	o.deferred = &deferredStatement{record: record, unit: unit, reported: reported}
}

// flushDeferred sends the deferred statement's record, if there is one.
// The primary-to-client loop calls it, and finish once both loops ended.
func (o *observer) flushDeferred(isLastInUnit bool) {
	if o.deferred == nil {
		return
	}
	deferred := o.deferred
	o.deferred = nil
	deferred.record.IsLastInUnit = isLastInUnit
	o.emitter.statement(deferred.record, deferred.unit, deferred.reported)
}

func (o *observer) reportParameter(body []byte) {
	var status pgproto3.ParameterStatus
	if err := status.Decode(body); err != nil {
		return
	}
	o.settings.report(status.Name, status.Value)
}

// countPassThrough keeps the accounting identity in pass-through: each
// CommandComplete, EmptyQueryResponse and non-FATAL ErrorResponse is one
// statement, seen and skipped with protocol_desync.
func (o *observer) countPassThrough(message wire.Message) {
	switch message.Type {
	case 'C', 'I':
		o.emitter.passThroughStatement()
	case 'E':
		var errorResponse pgproto3.ErrorResponse
		if message.IsLarge || errorResponse.Decode(message.Body()) != nil || !isFatal(errorResponse) {
			o.emitter.passThroughStatement()
		}
	}
}

// switchToPassThrough stops observing. The caller holds mu. The result
// fields belong to the primary-to-client loop, which resets them on its next
// message, so this is safe from either loop.
func (o *observer) switchToPassThrough(reason string, messageType byte) {
	if o.isPassThrough {
		return
	}
	o.isPassThrough = true
	o.isDiscarding = false
	o.queue.clear()
	o.logger.Warn("session switched to pass-through", "reason", reason, "message_type", string(messageType))
}

func (o *observer) recoverPanic(direction string, messageType byte) {
	recovered := recover()
	if recovered == nil {
		return
	}
	o.panics.Add(1)
	o.logger.Error("observer panic", "direction", direction, "message_type", string(messageType), "panic", fmt.Sprint(recovered))
	o.mu.Lock()
	defer o.mu.Unlock()
	o.switchToPassThrough("observer panic", messageType)
}

func isFatal(errorResponse pgproto3.ErrorResponse) bool {
	severity := errorResponse.SeverityUnlocalized
	if severity == "" {
		severity = errorResponse.Severity
	}
	return severity == "FATAL" || severity == "PANIC"
}

// copyValues deep-copies Bind parameters into one allocation: pgproto3's
// decoded values point into the framer's buffer, which the next read
// reuses.
func copyValues(values [][]byte) [][]byte {
	if values == nil {
		return nil
	}
	total := 0
	for _, value := range values {
		total += len(value)
	}
	backing := make([]byte, 0, total)
	copied := make([][]byte, len(values))
	for i, value := range values {
		if value == nil {
			continue
		}
		start := len(backing)
		backing = append(backing, value...)
		copied[i] = backing[start:len(backing):len(backing)]
	}
	return copied
}

func cutString(source []byte) (string, []byte, bool) {
	end := bytes.IndexByte(source, 0)
	if end < 0 {
		return "", nil, false
	}
	return string(source[:end]), source[end+1:], true
}
