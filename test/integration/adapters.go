//go:build integration

// Package integration holds the milestone 0 recheck harness and, from
// milestone 1, the end-to-end tests. The adapters here give the recheck and
// wal packages real primary and shadow reads over plain pgconn connections.
package integration

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hrbn/understudy/internal/digest"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/wal"
)

// maxKeptRowBytes bounds the rows a result keeps for an example diff (Recheck
// step 2).
const maxKeptRowBytes = 1 << 20

// JobRunner runs the job transaction from the Technical plan on one
// connection:
//
//	BEGIN READ ONLY ISOLATION LEVEL READ COMMITTED
//	SELECT set_config('statement_timeout', ...), set_config('lock_timeout', ...), <settings>
//	<the statement, extended protocol>
//	COMMIT
//
// A JobRunner isn't safe for concurrent use, because its connection isn't.
type JobRunner struct {
	Connection  *pgconn.PgConn
	LockTimeout time.Duration
}

// Run executes the query and hashes its result. A server error in the
// statement is reported in Result.SQLSTATE; an error return means the job
// didn't complete (connection lost, context ended, or the transaction setup
// failed).
func (r *JobRunner) Run(ctx context.Context, query model.Query, statementTimeout time.Duration) (model.Result, error) {
	if _, err := r.Connection.Exec(ctx, "BEGIN READ ONLY ISOLATION LEVEL READ COMMITTED").ReadAll(); err != nil {
		return model.Result{}, fmt.Errorf("begin: %w", err)
	}
	if err := r.applySettings(ctx, query.Settings, statementTimeout); err != nil {
		r.rollback(ctx)
		return model.Result{}, fmt.Errorf("settings: %w", err)
	}

	started := time.Now()
	reader := r.Connection.ExecParams(ctx, query.SQL, query.Params, query.ParamOIDs, query.ParamFormats, query.ResultFormats)
	hasher := digest.Acquire(digest.DefaultCanonicalMaxValueBytes)
	defer hasher.Release()
	hasher.Begin(columnsOf(reader.FieldDescriptions()))

	var result model.Result
	keptBytes := 0
	for reader.NextRow() {
		values := reader.Values()
		hasher.Row(values)
		if result.Truncated {
			continue
		}
		rowBytes := 0
		for _, value := range values {
			rowBytes += len(value)
		}
		if keptBytes+rowBytes > maxKeptRowBytes {
			result.Truncated = true
			continue
		}
		keptBytes += rowBytes
		result.Rows = append(result.Rows, copyRow(values))
	}
	_, statementErr := reader.Close()
	result.Completed = time.Now()
	result.Duration = result.Completed.Sub(started)
	result.Digest = hasher.End()

	var serverError *pgconn.PgError
	switch {
	case statementErr == nil:
		if _, err := r.Connection.Exec(ctx, "COMMIT").ReadAll(); err != nil {
			// A COMMIT cancelled by statement_timeout leaves the transaction
			// open and aborted; without a ROLLBACK every later BEGIN on this
			// connection fails with 25P02.
			r.rollback(ctx)
			return model.Result{}, fmt.Errorf("commit: %w", err)
		}
	case errors.As(statementErr, &serverError):
		result.SQLSTATE = model.SQLSTATE(serverError.Code)
		result.Rows, result.Truncated = nil, false
		r.rollback(ctx)
	default:
		return model.Result{}, statementErr
	}
	return result, nil
}

// applySettings sends every setting in one statement, as text parameters, so
// values are never spliced into SQL.
func (r *JobRunner) applySettings(ctx context.Context, settings []model.Setting, statementTimeout time.Duration) error {
	var sql strings.Builder
	sql.WriteString("SELECT set_config('statement_timeout', $1, true), set_config('lock_timeout', $2, true)")
	params := [][]byte{
		[]byte(fmt.Sprintf("%dms", max(statementTimeout.Milliseconds(), 1))),
		[]byte(fmt.Sprintf("%dms", max(r.LockTimeout.Milliseconds(), 1))),
	}
	for _, setting := range settings {
		fmt.Fprintf(&sql, ", set_config($%d, $%d, true)", len(params)+1, len(params)+2)
		params = append(params, []byte(setting.Name), []byte(setting.Value))
	}
	_, err := r.Connection.ExecParams(ctx, sql.String(), params, nil, nil, nil).Close()
	return err
}

func (r *JobRunner) rollback(ctx context.Context) {
	_, _ = r.Connection.Exec(ctx, "ROLLBACK").ReadAll()
}

func columnsOf(fields []pgconn.FieldDescription) []model.Column {
	columns := make([]model.Column, len(fields))
	for i, field := range fields {
		columns[i] = model.Column{
			Name:            field.Name,
			TableOID:        field.TableOID,
			AttributeNumber: field.TableAttributeNumber,
			TypeOID:         field.DataTypeOID,
			TypeModifier:    field.TypeModifier,
			Format:          field.Format,
		}
	}
	return columns
}

func copyRow(values [][]byte) [][]byte {
	row := make([][]byte, len(values))
	for i, value := range values {
		if value != nil {
			row[i] = append([]byte{}, value...)
		}
	}
	return row
}

// PrimaryQuerier runs confirming reads (P2) and, in the harness, first-pass
// reads (P0) on the primary. It implements recheck.PrimaryQuerier.
type PrimaryQuerier struct {
	Runner JobRunner
}

// Query runs the job transaction with the given statement timeout.
func (p *PrimaryQuerier) Query(ctx context.Context, query model.Query, timeout time.Duration) (model.Result, error) {
	return p.Runner.Run(ctx, query, timeout)
}

// ErrGateTimeout means the shadow didn't apply past a job's stamp within the
// gate's age bound; the proxy drops such a job with lag_exceeded_gate_window.
var ErrGateTimeout = errors.New("shadow did not apply past the stamp within the gate window")

// ShadowQuerier waits until the shadow has applied past the stamp, then runs
// the job transaction on the shadow. It implements recheck.ShadowQuerier.
type ShadowQuerier struct {
	Runner           JobRunner
	Progress         *ProgressWatcher
	MaxWait          time.Duration
	StatementTimeout time.Duration
	// LastWait is how long the last Query waited at the gate.
	LastWait time.Duration
}

// Query waits at the gate, then runs the query on the shadow.
func (s *ShadowQuerier) Query(ctx context.Context, query model.Query, stamp model.LSN) (model.Result, error) {
	waited, err := s.Progress.WaitFor(ctx, stamp, s.MaxWait)
	s.LastWait = waited
	if err != nil {
		return model.Result{}, err
	}
	return s.Runner.Run(ctx, query, s.StatementTimeout)
}

// ProgressWatcher polls a progress source on one connection, as the gate
// does, and wakes jobs whose stamp the shadow has applied past.
type ProgressWatcher struct {
	source       wal.ProgressSource
	pollInterval time.Duration
	pollTimeout  time.Duration

	mu       sync.Mutex
	applied  model.LSN
	hasValue bool
	changed  chan struct{}
	polls    int
	failures int
	pollTime time.Duration
}

// NewProgressWatcher returns a watcher; call Run to start polling.
func NewProgressWatcher(source wal.ProgressSource, pollInterval, pollTimeout time.Duration) *ProgressWatcher {
	return &ProgressWatcher{source: source, pollInterval: pollInterval, pollTimeout: pollTimeout, changed: make(chan struct{})}
}

// Run polls until ctx ends.
func (w *ProgressWatcher) Run(ctx context.Context) {
	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()
	for {
		pollCtx, cancel := context.WithTimeout(ctx, w.pollTimeout)
		pollStarted := time.Now()
		applied, err := w.source.Applied(pollCtx)
		pollDuration := time.Since(pollStarted)
		cancel()
		w.mu.Lock()
		w.polls++
		w.pollTime += pollDuration
		if err != nil {
			if !errors.Is(err, wal.ErrNoProgress) {
				w.failures++
			}
		} else if !w.hasValue || applied > w.applied {
			w.applied, w.hasValue = applied, true
			close(w.changed)
			w.changed = make(chan struct{})
		}
		w.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// WaitFor blocks until the applied position is at or past stamp, or maxWait
// passes. It returns how long it waited.
func (w *ProgressWatcher) WaitFor(ctx context.Context, stamp model.LSN, maxWait time.Duration) (time.Duration, error) {
	started := time.Now()
	deadline := time.NewTimer(maxWait)
	defer deadline.Stop()
	for {
		w.mu.Lock()
		reached := w.hasValue && w.applied >= stamp
		changed := w.changed
		w.mu.Unlock()
		if reached {
			return time.Since(started), nil
		}
		select {
		case <-changed:
		case <-deadline.C:
			return time.Since(started), ErrGateTimeout
		case <-ctx.Done():
			return time.Since(started), ctx.Err()
		}
	}
}

// Stats returns the number of polls, the number of failed polls (other
// than ErrNoProgress) and the total time spent polling.
func (w *ProgressWatcher) Stats() (polls, failures int, pollTime time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.polls, w.failures, w.pollTime
}

// AdmitAllBudget admits every recheck and records what it's charged. The
// milestone 0 harness measures cost; the real budget comes in milestone 3.
type AdmitAllBudget struct {
	TimeoutFactor float64
	MinTimeout    time.Duration
	MaxTimeout    time.Duration

	mu      sync.Mutex
	charged time.Duration
	rounds  int
}

// Reserve always admits, with TimeoutFactor times P0's duration as the
// timeout, between MinTimeout and MaxTimeout.
func (b *AdmitAllBudget) Reserve(p0Duration time.Duration) (time.Duration, bool) {
	timeout := time.Duration(float64(p0Duration) * b.TimeoutFactor)
	return min(max(timeout, b.MinTimeout), b.MaxTimeout), true
}

// ReserveOverdraft gives the timeout Reserve would.
func (b *AdmitAllBudget) ReserveOverdraft(p0Duration time.Duration) time.Duration {
	timeout, _ := b.Reserve(p0Duration)
	return timeout
}

// Settle records the primary time a read used.
func (b *AdmitAllBudget) Settle(_, actual time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.charged += actual
	b.rounds++
}

// Charged returns the total primary time and the number of rounds charged.
func (b *AdmitAllBudget) Charged() (time.Duration, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.charged, b.rounds
}

// InsertPositionReader reads pg_current_wal_insert_lsn() on one primary
// connection, for the WAL sampler.
type InsertPositionReader struct {
	Connection *pgconn.PgConn
}

// CurrentInsertLSN returns the primary's WAL insert position.
func (r *InsertPositionReader) CurrentInsertLSN(ctx context.Context) (model.LSN, error) {
	return queryLSN(ctx, r.Connection, "SELECT pg_current_wal_insert_lsn()::text", nil)
}

// queryLSN runs a one-value query that returns an LSN as text. NULL or no
// row is wal.ErrNoProgress.
func queryLSN(ctx context.Context, connection *pgconn.PgConn, sql string, params [][]byte) (model.LSN, error) {
	reader := connection.ExecParams(ctx, sql, params, nil, nil, nil)
	var text []byte
	isFound := false
	for reader.NextRow() {
		if value := reader.Values()[0]; value != nil {
			text, isFound = append([]byte{}, value...), true
		}
	}
	if _, err := reader.Close(); err != nil {
		return 0, err
	}
	if !isFound {
		return 0, wal.ErrNoProgress
	}
	return model.ParseLSN(string(text))
}

// SubscriptionProgress is the first progress source candidate: the apply
// worker's latest_end_lsn from pg_stat_subscription on the shadow. It costs
// the primary nothing.
type SubscriptionProgress struct {
	Connection   *pgconn.PgConn
	Subscription string
	// ShadowVersionNum is the shadow's server_version_num; Postgres 15 has no
	// leader_pid column.
	ShadowVersionNum int
}

// Applied returns the apply worker's latest_end_lsn.
func (s *SubscriptionProgress) Applied(ctx context.Context) (model.LSN, error) {
	filter := "leader_pid IS NULL AND relid IS NULL"
	if s.ShadowVersionNum < 160000 {
		filter = "relid IS NULL"
	}
	sql := "SELECT latest_end_lsn::text FROM pg_stat_subscription WHERE subname = $1 AND " + filter
	return queryLSN(ctx, s.Connection, sql, [][]byte{[]byte(s.Subscription)})
}

// SlotProgress is the second candidate: confirmed_flush_lsn of the
// subscription's slot, read on the primary.
type SlotProgress struct {
	Connection *pgconn.PgConn
	Slot       string
}

// Applied returns the slot's confirmed_flush_lsn.
func (s *SlotProgress) Applied(ctx context.Context) (model.LSN, error) {
	sql := "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1"
	return queryLSN(ctx, s.Connection, sql, [][]byte{[]byte(s.Slot)})
}
