// Package classify decides, off the hot path, which statements are safe to
// run on the shadow. It reads statement records from sessions, keeps each
// session's settings, isolation and transaction state, applies the rules of
// the design's Classification section, and emits either a shadow job or a
// skip. Each session's records are handled by one worker, in order.
package classify

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/compare"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
)

// Config holds the classifier's settings (classify.* and settings.* in the
// config).
type Config struct {
	Workers          int
	WorkerChannel    int
	MaxInflightBytes int64
	// MaxHeldBytes bounds the reads held until their unit ends, apart from
	// MaxInflightBytes, so held reads can't fill the allowance the records
	// that release them need.
	MaxHeldBytes     int64
	CacheEntries     int
	Allowlist        []string
	Ignore           []string
	DeniedViews      []string
	AllowedFunctions []string
}

// recordOverhead approximates the fixed bytes of a queued record, so the
// in-flight bound also limits records with little SQL.
const recordOverhead = 512

// Classifier implements model.RecordSink.
type Classifier struct {
	config    Config
	lists     settingLists
	rules     ruleConfig
	snapshots func() *catalog.Snapshot
	jobs      model.JobSink
	outcomes  model.OutcomeSink
	clock     model.Clock
	logger    *slog.Logger

	channels    []chan model.StatementRecord
	inflight    atomic.Int64
	held        atomic.Int64 // bytes of held reads, bounded by MaxHeldBytes
	nextJobID   atomic.Uint64
	parseCache  *lru[sqlHash, parsedSQL]
	ruleCache   *lru[ruleKey, analysis]
	workerGroup sync.WaitGroup

	describedShapes sync.Map
	describedCount  atomic.Int64

	// stopMutex orders Send against Stop: once isStopping is set under the
	// write lock, no send can put a record in a channel the workers have
	// stopped reading.
	stopMutex     sync.RWMutex
	isStopping    bool
	stopRequested chan struct{}
	abandoned     chan struct{}
	abandonOnce   sync.Once
}

// New returns a classifier. snapshots returns the primary's current
// catalog snapshot, or nil before the first load.
func New(config Config, snapshots func() *catalog.Snapshot, jobs model.JobSink, outcomes model.OutcomeSink,
	clock model.Clock, logger *slog.Logger,
) *Classifier {
	if config.Workers < 1 {
		config.Workers = 1
	}
	classifier := &Classifier{
		config: config, lists: newSettingLists(config.Allowlist, config.Ignore),
		rules:     ruleConfig{deniedViews: nameSet(config.DeniedViews), allowedFunctions: nameSet(config.AllowedFunctions)},
		snapshots: snapshots, jobs: jobs, outcomes: outcomes, clock: clock, logger: logger,
		parseCache:    newLRU[sqlHash, parsedSQL](config.CacheEntries),
		ruleCache:     newLRU[ruleKey, analysis](config.CacheEntries),
		stopRequested: make(chan struct{}), abandoned: make(chan struct{}),
	}
	for range config.Workers {
		classifier.channels = append(classifier.channels, make(chan model.StatementRecord, config.WorkerChannel))
	}
	return classifier
}

func nameSet(names []string) map[string]bool {
	set := map[string]bool{}
	for _, name := range names {
		set[strings.ToLower(name)] = true
	}
	return set
}

// Start runs the workers.
func (c *Classifier) Start() {
	for index, channel := range c.channels {
		classifierWorker := &worker{classifier: c, sessions: map[uint64]*sessionState{}, index: index}
		c.workerGroup.Go(func() { classifierWorker.run(channel) })
	}
}

func (c *Classifier) channelFor(sessionID uint64) chan model.StatementRecord {
	// Fibonacci hashing spreads sequential session IDs across workers.
	return c.channels[(sessionID*0x9E3779B97F4A7C15>>32)%uint64(len(c.channels))]
}

func recordCost(record model.StatementRecord) int64 {
	return int64(record.Size) + recordOverhead
}

// Send queues a record without blocking. It returns false when the record
// was dropped because the worker's channel is full or the in-flight byte
// bound would be passed; the session then counts the statement as
// classifier_backlog. After Stop, a statement record is counted as dropped
// with drain here, and Send returns true.
func (c *Classifier) Send(record model.StatementRecord) bool {
	c.stopMutex.RLock()
	defer c.stopMutex.RUnlock()
	if c.isStopping {
		c.countDrain(record)
		return true
	}
	cost := recordCost(record)
	if c.inflight.Add(cost) > c.config.MaxInflightBytes {
		c.inflight.Add(-cost)
		return false
	}
	select {
	case c.channelFor(record.SessionID) <- record:
		return true
	default:
		c.inflight.Add(-cost)
		return false
	}
}

// SendFinal delivers the end-of-session record, waiting for room in the
// channel. It returns when ctx ends or the classifier stops; the worker then
// drops the session's state when it stops.
func (c *Classifier) SendFinal(ctx context.Context, record model.StatementRecord) {
	c.stopMutex.RLock()
	defer c.stopMutex.RUnlock()
	if c.isStopping {
		return
	}
	cost := recordCost(record)
	c.inflight.Add(cost)
	select {
	case c.channelFor(record.SessionID) <- record:
	case <-ctx.Done():
		c.inflight.Add(-cost)
	case <-c.stopRequested:
		c.inflight.Add(-cost)
	}
}

func (c *Classifier) countDrain(record model.StatementRecord) {
	if record.Kind == model.RecordStatement {
		c.outcomes.Outcome("", outcome.Unknown, outcome.Dropped, outcome.Drain)
	}
}

// Stop is drain step 4 for the classifier: the workers handle the records
// already in their channels until ctx ends, and records left then are
// dropped with drain. It returns when every worker has stopped.
func (c *Classifier) Stop(ctx context.Context) error {
	c.stopMutex.Lock()
	c.isStopping = true
	c.stopMutex.Unlock()
	close(c.stopRequested)
	finished := make(chan struct{})
	go func() {
		c.workerGroup.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-ctx.Done():
		c.abandonOnce.Do(func() { close(c.abandoned) })
		<-finished
	}
	return nil
}

// worker owns the state of the sessions assigned to it.
type worker struct {
	classifier *Classifier
	sessions   map[uint64]*sessionState
	index      int
}

func (w *worker) run(channel chan model.StatementRecord) {
	for {
		select {
		case <-w.classifier.abandoned:
			w.dropRemaining(channel)
			return
		case record := <-channel:
			w.receive(record)
		case <-w.classifier.stopRequested:
			for {
				select {
				case <-w.classifier.abandoned:
					w.dropRemaining(channel)
					return
				case record := <-channel:
					w.receive(record)
				default:
					w.dropPending()
					return
				}
			}
		}
	}
}

func (w *worker) receive(record model.StatementRecord) {
	w.classifier.inflight.Add(-recordCost(record))
	w.handle(record)
}

// dropRemaining counts every statement still queued or buffered as
// dropped with drain.
func (w *worker) dropRemaining(channel chan model.StatementRecord) {
	for {
		select {
		case record := <-channel:
			w.classifier.inflight.Add(-recordCost(record))
			w.classifier.countDrain(record)
		default:
			w.dropPending()
			return
		}
	}
}

func (w *worker) dropPending() {
	for id, state := range w.sessions {
		for _, record := range state.pending {
			w.classifier.countDrain(record)
		}
		w.dropHeld(state)
		delete(w.sessions, id)
	}
}

func (w *worker) handle(record model.StatementRecord) {
	state, found := w.sessions[record.SessionID]
	if !found {
		state = newSessionState(record, w.classifier.lists)
		w.sessions[record.SessionID] = state
	}
	if record.Sequence != state.lastSequence+1 {
		// A record was dropped: it may have been a write, a SET, or the end
		// of the buffered Query.
		w.flushPending(state, outcome.SplitMismatch)
		state.isTainted = true
		state.isUnitDirty = true
		state.hasUnitUnknownWrite = true
	}
	state.lastSequence = record.Sequence
	switch record.Kind {
	case model.RecordStatement:
		if record.QueryIndex >= 0 {
			if len(state.pending) > 0 && record.QueryIndex == 0 {
				w.flushPending(state, outcome.SplitMismatch)
			}
			state.pending = append(state.pending, record)
			return
		}
		w.classifyRecord(state, record, nil, 0)
	case model.RecordQueryEnd:
		w.finishQuery(state, record.StatementCount)
	case model.RecordSessionEnd:
		w.flushPending(state, outcome.SplitMismatch)
		// The server rolls back a transaction still open at disconnect.
		w.releaseHeld(state, true)
		delete(w.sessions, record.SessionID)
	}
}

// flushPending skips the buffered statements of a Query whose end never
// arrived, with reason.
func (w *worker) flushPending(state *sessionState, reason outcome.Reason) {
	for _, record := range state.pending {
		w.classifyRecord(state, record, nil, reason)
	}
	state.pending = nil
}

// finishQuery classifies the statements of a simple Query once its end is
// known. If the split has fewer statements than there were results, or
// the Query ended without an error and the counts differ, every statement
// is skipped with split_mismatch.
func (w *worker) finishQuery(state *sessionState, resultCount int) {
	records := state.pending
	state.pending = nil
	if len(records) == 0 {
		return
	}
	parsed := w.parse(records[0].SQL, state, records[0])
	isMismatch := len(records) != resultCount
	if !parsed.isRejected {
		hasFailed := records[len(records)-1].SQLSTATE.Failed()
		isMismatch = isMismatch || len(parsed.statements) < resultCount ||
			(!hasFailed && len(parsed.statements) != resultCount)
	}
	for i, record := range records {
		switch {
		case isMismatch:
			w.classifyRecord(state, record, nil, outcome.SplitMismatch)
		case parsed.isRejected:
			w.classifyRecord(state, record, nil, outcome.Unparseable)
		default:
			w.classifyRecord(state, record, &parsed.statements[i], 0)
		}
	}
	// Outside a block, the Query was its own implicit transaction, which a
	// failed statement rolled back.
	if !state.isUnitExplicitBlock {
		w.releaseHeld(state, records[len(records)-1].SQLSTATE.Failed())
	}
}

func (w *worker) parse(sql string, state *sessionState, record model.StatementRecord) parsedSQL {
	values := state.settings(record, w.classifier.snapshots(), w.classifier.lists)
	isNonStandard := strings.EqualFold(values["standard_conforming_strings"], "off")
	key := hashSQL(sql, isNonStandard)
	if parsed, found := w.classifier.parseCache.lookup(key); found {
		return parsed
	}
	parsed := parseSQL(sql, isNonStandard)
	w.classifier.parseCache.store(key, parsed)
	return parsed
}

// describeShape gives the results store a shape's normalized SQL the first
// time this classifier sees the shape. The set of described shapes is
// bounded like the store's shapes: past maxDescribedShapes, new shapes are
// still passed on, and the store ignores those it already has.
func (c *Classifier) describeShape(shape, sql string) {
	if shape == "" || sql == "" {
		return
	}
	if _, isDescribed := c.describedShapes.Load(shape); isDescribed {
		return
	}
	if c.describedCount.Load() < maxDescribedShapes {
		if _, wasDescribed := c.describedShapes.LoadOrStore(shape, struct{}{}); !wasDescribed {
			c.describedCount.Add(1)
		}
	}
	c.outcomes.DescribeShape(shape, sql)
}

// maxDescribedShapes bounds the classifier's memory of described shapes.
const maxDescribedShapes = 100_000

// decision is the classifier's answer for one statement.
type decision struct {
	shape  string
	kind   outcome.Kind
	reason outcome.Reason
}

// classifyRecord decides one statement and updates the session. statement
// is the statement's parse when the caller already split a Query; forced is
// a reason the caller decided, such as split_mismatch.
func (w *worker) classifyRecord(state *sessionState, record model.StatementRecord, statement *parsedStatement, forced outcome.Reason) {
	snapshot := w.classifier.snapshots()
	if state.hasUnit && record.UnitID != state.unitID {
		// The unit ended without a statement the classifier saw end it.
		w.releaseHeld(state, false)
	}
	state.startUnit(record, snapshot)
	result := statementResult{isUnknown: true}
	decided := w.decide(state, record, snapshot, statement, forced, &result)
	switch {
	case decided.reason != 0:
		w.classifier.outcomes.Outcome(decided.shape, decided.kind, decided.reason.Outcome(), decided.reason)
	case state.isHoldable(record):
		w.hold(state, record, w.buildJob(state, record, snapshot, decided), decided.shape, result.readTables)
	default:
		w.classifier.jobs.Submit(w.buildJob(state, record, snapshot, decided))
	}
	if record.Reason != 0 && record.SQL == "" {
		state.applyStub(record)
	} else {
		state.noteWrites(record, result)
		state.applyStatement(record, result, w.classifier.lists)
		if result.effect != nil && result.effect.kind == effectEnd {
			w.releaseHeld(state, isRollback(record))
		}
	}
	// The ReadyForQuery after an extended-protocol statement closed its
	// unit. Several Executes before one Sync were one implicit transaction,
	// which a failed statement, always the last, rolled back.
	if record.QueryIndex < 0 && record.IsLastInUnit {
		w.releaseHeld(state, record.SQLSTATE.Failed())
	}
}

// isRollback reports whether a transaction-ending statement rolled its
// transaction back: ROLLBACK, a COMMIT of a failed transaction (tagged
// ROLLBACK), or a statement that failed.
func isRollback(record model.StatementRecord) bool {
	return record.SQLSTATE.Failed() || strings.EqualFold(record.CommandTag, "ROLLBACK")
}

// maxHeldPerSession bounds one session's held reads, next to the global
// bound classify.max_held_bytes gives.
const maxHeldPerSession = 1024

// hold keeps a prefix read's job until its unit ends. Its cost counts
// against classify.max_held_bytes; past that bound, or past
// maxHeldPerSession, the read is dropped with hold_full.
func (w *worker) hold(state *sessionState, record model.StatementRecord, job model.Job, shape string, tables []uint32) {
	cost := recordCost(record)
	if len(state.heldReads) >= maxHeldPerSession || w.classifier.held.Add(cost) > w.classifier.config.MaxHeldBytes {
		if len(state.heldReads) < maxHeldPerSession {
			w.classifier.held.Add(-cost)
		}
		w.classifier.outcomes.Outcome(shape, outcome.Eligible, outcome.Dropped, outcome.HoldFull)
		return
	}
	state.heldReads = append(state.heldReads, heldRead{job: job, shape: shape, tables: tables, cost: cost})
}

// releaseHeld ends the unit's held reads. After a rollback nothing the
// unit wrote reaches the shadow, so every read is submitted; otherwise a
// read is skipped with own_write if the unit wrote a table it depends on.
// The unit's write set is cleared.
func (w *worker) releaseHeld(state *sessionState, isRolledBack bool) {
	for _, held := range state.heldReads {
		w.classifier.held.Add(-held.cost)
		if !isRolledBack && state.hasWrittenAny(held.tables) {
			w.classifier.outcomes.Outcome(held.shape, outcome.Eligible, outcome.Skipped, outcome.OwnWrite)
			continue
		}
		held.job.Created = w.classifier.clock.Now()
		w.classifier.jobs.Submit(held.job)
	}
	state.heldReads = nil
	state.clearUnitWrites()
}

// dropHeld counts the session's held reads as dropped with drain.
func (w *worker) dropHeld(state *sessionState) {
	for _, held := range state.heldReads {
		w.classifier.held.Add(-held.cost)
		w.classifier.outcomes.Outcome(held.shape, outcome.Eligible, outcome.Dropped, outcome.Drain)
	}
	state.heldReads = nil
}

// decide applies the checks in the order item 37 gives: session reasons,
// the catalog, parsing and the split, rule 1, the primary's result, then
// rules 2 to 7. It fills result for the state update.
func (w *worker) decide(state *sessionState, record model.StatementRecord, snapshot *catalog.Snapshot,
	statement *parsedStatement, forced outcome.Reason, result *statementResult,
) decision {
	if record.Reason != 0 {
		return decision{kind: outcome.Unknown, reason: record.Reason}
	}
	if statement == nil && forced == 0 && !record.IsFunctionCall {
		parsed := w.parse(record.SQL, state, record)
		switch {
		case parsed.isRejected:
			forced = outcome.Unparseable
		case parsed.isEmptyQuery:
			result.isUnknown = false
			result.effect = &statementEffect{kind: effectHarmless}
			return decision{kind: outcome.NotEligible, reason: outcome.EmptyQuery}
		case len(parsed.statements) != 1:
			forced = outcome.SplitMismatch
		default:
			statement = &parsed.statements[0]
		}
	}
	if statement != nil {
		result.isUnknown = false
		result.effect = &statement.effect
	}
	shape := ""
	if statement != nil {
		shape = statement.fingerprint
		w.classifier.describeShape(shape, statement.normalized)
	}
	if snapshot == nil {
		result.canWrite = true
		return decision{shape: shape, kind: outcome.Unknown, reason: outcome.CatalogNotLoaded}
	}
	if snapshot.Database != "" && state.database != snapshot.Database {
		result.canWrite = true
		return decision{shape: shape, kind: outcome.Unknown, reason: outcome.OtherDatabase}
	}
	if forced != 0 {
		return decision{shape: shape, kind: outcome.Unknown, reason: forced}
	}
	if record.IsFunctionCall {
		result.isUnknown = true
		return decision{kind: outcome.NotEligible, reason: outcome.NotSelect}
	}

	values := state.settings(record, snapshot, w.classifier.lists)
	path := state.searchPath(values)
	analyzed := w.analyze(statement, state, snapshot, path)
	result.canWrite = analyzed.canWrite
	result.readTables, result.writeTargets, result.isWriteKnown = analyzed.readTables, analyzed.writeTargets, analyzed.isWriteKnown
	notEligible := func(reason outcome.Reason) decision {
		return decision{shape: shape, kind: outcome.NotEligible, reason: reason}
	}
	switch {
	case analyzed.reasons[ruleStatementKind] != 0:
		return notEligible(analyzed.reasons[ruleStatementKind])
	case record.RowLimit > 0 || record.IsPortalSuspended:
		return notEligible(outcome.Cursor)
	}

	eligible := func(reason outcome.Reason) decision {
		return decision{shape: shape, kind: outcome.Eligible, reason: reason}
	}
	switch {
	case record.Columns == nil && !record.SQLSTATE.Failed():
		return eligible(outcome.NoRowDescription)
	case record.SQLSTATE.Failed() && compare.Classify(record.SQLSTATE) != compare.QueryError:
		return eligible(outcome.PrimaryFailed)
	}
	if reason := analyzed.reasons[ruleFunctions]; reason != 0 {
		return eligible(reason)
	}
	if hasTimeLiteralParameter(record.Params, record.ParamFormats, record.ParamOIDs) {
		return eligible(outcome.TimeLiteral)
	}
	if reason := analyzed.reasons[ruleRelations]; reason != 0 {
		return eligible(reason)
	}
	if reason := analyzed.reasons[ruleDeterminism]; reason != 0 {
		return eligible(reason)
	}
	if hasFloatOutputAggregate(analyzed.outputAggregates, record.Columns) {
		return eligible(outcome.FloatAggregate)
	}
	if reason := analyzed.reasons[ruleLimit]; reason != 0 {
		return eligible(reason)
	}
	// Rule 6 reports the narrowest cause first: the failed transaction, the
	// dirty unit, then the tainted session.
	switch {
	case record.StatusBefore == 'E':
		return eligible(outcome.FailedTransaction)
	case state.isUnitDirty:
		return eligible(outcome.AfterWrite)
	case state.isTainted:
		return eligible(outcome.SessionTainted)
	case !state.isReadCommitted():
		return eligible(outcome.Isolation)
	}
	if hasBinaryCustomType(record, snapshot) {
		return eligible(outcome.BinaryCustomType)
	}
	return eligible(0)
}

// analyze returns rules 1 to 5 for a statement, from the rule cache.
func (w *worker) analyze(statement *parsedStatement, state *sessionState, snapshot *catalog.Snapshot, path catalog.SearchPath) analysis {
	key := ruleKey{
		sql:        hashSQL(statement.text, false),
		searchPath: strings.Join(path, ","),
		user:       state.user,
		snapshotID: snapshot.ID,
	}
	if cached, found := w.classifier.ruleCache.lookup(key); found {
		return cached
	}
	analyzed := analyzeStatement(statement.tree, snapshot, path, w.classifier.rules)
	w.classifier.ruleCache.store(key, analyzed)
	return analyzed
}

// hasFloatOutputAggregate is rule 4's check of aggregate output columns
// against their RowDescription types. A position past the columns counts
// as float, because the type can't be checked.
func hasFloatOutputAggregate(positions []int, columns []model.Column) bool {
	for _, position := range positions {
		if position >= len(columns) {
			return true
		}
		if typeOID := columns[position].TypeOID; typeOID == catalog.Float4OID || typeOID == catalog.Float8OID {
			return true
		}
	}
	return false
}

// hasBinaryCustomType is rule 7: a binary-format parameter or result of a
// user-defined composite or array type, whose bytes carry type OIDs that
// differ between databases.
func hasBinaryCustomType(record model.StatementRecord, snapshot *catalog.Snapshot) bool {
	for i, typeOID := range record.ParamOIDs {
		if parameterFormat(record.ParamFormats, i) == 1 && snapshot.IsCustomCompositeOrArray(typeOID) {
			return true
		}
	}
	for _, column := range record.Columns {
		if column.Format == 1 && snapshot.IsCustomCompositeOrArray(column.TypeOID) {
			return true
		}
	}
	return false
}

// buildJob builds the shadow job for a statement that passed every rule.
func (w *worker) buildJob(state *sessionState, record model.StatementRecord, snapshot *catalog.Snapshot, decided decision) model.Job {
	values := state.settings(record, snapshot, w.classifier.lists)
	sql := record.SQL
	if record.QueryIndex >= 0 {
		parsed := w.parse(record.SQL, state, record)
		if record.QueryIndex < len(parsed.statements) {
			sql = parsed.statements[record.QueryIndex].text
		}
	}
	p0 := model.Result{
		Digest: record.Digest, SQLSTATE: record.SQLSTATE,
		Duration: record.PrimaryDuration, Completed: record.Completed,
	}
	if p0.Digest.Columns == nil {
		p0.Digest.Columns = record.Columns
	}
	return model.Job{
		ID:        w.classifier.nextJobID.Add(1),
		SessionID: record.SessionID,
		Query: model.Query{
			SQL: sql, Params: record.Params, ParamFormats: record.ParamFormats, ParamOIDs: record.ParamOIDs,
			ResultFormats: record.ResultFormats, Settings: state.jobSettings(values, w.classifier.lists),
			Shape: decided.shape,
		},
		P0:      p0,
		Created: w.classifier.clock.Now(),
	}
}
