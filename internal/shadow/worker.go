package shadow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hrbn/understudy/internal/model"
)

// ErrDrained is passed to Dispatch for a job that drain cut short.
var ErrDrained = errors.New("shadow: job cut short by drain")

const (
	closeTimeout = time.Second
	// jobMargin is added to the statement and lock timeouts for the
	// client-side deadline, so the server's timeout fires first.
	jobMargin  = 2 * time.Second
	minBackoff = 100 * time.Millisecond
	maxBackoff = 5 * time.Second
	// A connection idle this long is pinged before it runs a job. While
	// the breaker is open no job reaches the workers, so their connections
	// can die unnoticed in a shadow restart; without the ping, the first
	// trial job after the restart would fail on one and trip the breaker
	// again.
	idleCheckAfter = time.Second
	pingTimeout    = time.Second
	beginJob       = "BEGIN READ ONLY ISOLATION LEVEL READ COMMITTED"
	commitJob      = "COMMIT"
	rollbackJob    = "ROLLBACK"
)

// WorkerConfig holds the shadow.* settings.
type WorkerConfig struct {
	Workers          int
	StatementTimeout time.Duration
	LockTimeout      time.Duration
}

// JobSource is the gate's ready queue.
type JobSource interface {
	Next(ctx context.Context) (model.Job, bool)
}

// ResultDispatcher receives each job the worker ran.
type ResultDispatcher interface {
	Dispatch(job model.Job, result model.Result, err error)
}

// Pool is the shadow worker pool.
type Pool struct {
	config     WorkerConfig
	dialer     Dialer
	jobs       JobSource
	dispatcher ResultDispatcher
	breaker    model.BreakerReporter
	types      *TypeMapper
	clock      model.Clock
	logger     *slog.Logger

	group sync.WaitGroup
	// stopTaking ends Next; abortJobs cuts short the jobs in flight.
	takeCtx    context.Context
	stopTaking context.CancelFunc
	abortCtx   context.Context
	abortJobs  context.CancelFunc
}

// NewPool returns a pool; Start runs it.
func NewPool(config WorkerConfig, dialer Dialer, jobs JobSource, dispatcher ResultDispatcher,
	breaker model.BreakerReporter, types *TypeMapper, clock model.Clock, logger *slog.Logger,
) *Pool {
	return &Pool{
		config: config, dialer: dialer, jobs: jobs, dispatcher: dispatcher, breaker: breaker, types: types,
		clock: clock, logger: logger,
	}
}

// Start runs the workers until Stop.
func (p *Pool) Start(ctx context.Context) {
	p.takeCtx, p.stopTaking = context.WithCancel(ctx)
	p.abortCtx, p.abortJobs = context.WithCancel(context.WithoutCancel(ctx))
	for range max(p.config.Workers, 1) {
		p.group.Go(p.run)
	}
}

// Stop is the workers' part of drain step 4: they take no new job and
// finish the ones they hold, which are cut short with drain when ctx ends.
func (p *Pool) Stop(ctx context.Context) error {
	p.stopTaking()
	finished := make(chan struct{})
	go func() {
		p.group.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-ctx.Done():
		p.abortJobs()
		<-finished
	}
	p.abortJobs()
	return nil
}

func (p *Pool) run() {
	var connection Conn
	defer func() {
		if connection != nil {
			_ = connection.Close()
		}
	}()
	backoff := minBackoff
	var lastUsed time.Time
	for {
		for connection == nil {
			dialed, err := p.dial()
			if err == nil {
				connection, backoff, lastUsed = dialed, minBackoff, p.clock.Now()
				break
			}
			if p.takeCtx.Err() != nil {
				return
			}
			p.logger.Debug("shadow connection failed", "error", err, "retry_in", backoff)
			p.breaker.Attempt(false)
			if !p.sleep(backoff) {
				return
			}
			backoff = min(2*backoff, maxBackoff)
		}
		job, ok := p.jobs.Next(p.takeCtx)
		if !ok {
			return
		}
		if p.clock.Now().Sub(lastUsed) >= idleCheckAfter {
			fresh, err := p.replaceIfDead(connection)
			connection = fresh
			if err != nil {
				if p.abortCtx.Err() != nil {
					err = ErrDrained
				}
				p.dispatcher.Dispatch(job, model.Result{}, err)
				continue
			}
		}
		result, err := p.runJob(connection, job)
		lastUsed = p.clock.Now()
		if err != nil {
			_ = connection.Close()
			connection = nil
			if p.abortCtx.Err() != nil {
				err = ErrDrained
			}
		}
		p.dispatcher.Dispatch(job, result, err)
	}
}

// replaceIfDead pings an idle connection and, if the ping fails, closes it
// and dials once. A dead idle connection isn't a failure of the shadow, so
// it isn't reported to the breaker; a failed redial is returned for the
// job, which counts it. Both use the abort context: the job is already
// taken, so a drain that has only stopped taking jobs lets it finish.
func (p *Pool) replaceIfDead(connection Conn) (Conn, error) {
	ctx, cancel := context.WithTimeout(p.abortCtx, pingTimeout)
	err := connection.Ping(ctx)
	cancel()
	if err == nil {
		return connection, nil
	}
	_ = connection.Close()
	ctx, cancel = context.WithTimeout(p.abortCtx, p.config.StatementTimeout+jobMargin)
	defer cancel()
	fresh, err := p.dialer(ctx)
	if err != nil {
		return nil, err
	}
	return fresh, nil
}

func (p *Pool) dial() (Conn, error) {
	ctx, cancel := context.WithTimeout(p.takeCtx, p.config.StatementTimeout+jobMargin)
	defer cancel()
	return p.dialer(ctx)
}

func (p *Pool) sleep(d time.Duration) bool {
	timer := p.clock.NewTimer(d)
	defer timer.Stop()
	select {
	case <-p.takeCtx.Done():
		return false
	case <-timer.C():
		return true
	}
}

// runJob runs the job transaction from the design (Shadow jobs, gate and
// workers). A server error anywhere in it is the job's SQLSTATE; an error
// return means the connection must be replaced.
func (p *Pool) runJob(connection Conn, job model.Job) (model.Result, error) {
	ctx, cancel := context.WithTimeout(p.abortCtx, p.config.StatementTimeout+p.config.LockTimeout+jobMargin)
	defer cancel()
	if failed, err := serverFailure(connection.Exec(ctx, beginJob)); err != nil || failed.SQLSTATE.Failed() {
		return failed, err
	}
	settings, err := connection.Query(ctx, settingsQuery(job.Query.Settings, p.config.StatementTimeout, p.config.LockTimeout))
	if err != nil {
		return model.Result{}, err
	}
	if settings.SQLSTATE.Failed() {
		return p.rollback(ctx, connection, settings)
	}
	query := job.Query
	query.ParamOIDs = p.types.ShadowParamOIDs(query.ParamOIDs)
	result, err := connection.Query(ctx, query)
	if err != nil {
		return model.Result{}, err
	}
	if result.SQLSTATE.Failed() {
		return p.rollback(ctx, connection, result)
	}
	if failed, err := serverFailure(connection.Exec(ctx, commitJob)); err != nil || failed.SQLSTATE.Failed() {
		// A COMMIT cancelled by statement_timeout leaves the transaction
		// aborted; without a ROLLBACK every later BEGIN fails.
		if _, rollbackErr := serverFailure(connection.Exec(ctx, rollbackJob)); rollbackErr != nil {
			return model.Result{}, rollbackErr
		}
		return failed, err
	}
	return result, nil
}

func (p *Pool) rollback(ctx context.Context, connection Conn, failed model.Result) (model.Result, error) {
	if _, err := serverFailure(connection.Exec(ctx, rollbackJob)); err != nil {
		return model.Result{}, err
	}
	return failed, nil
}

// serverFailure turns a server error from Exec into a failed result, and
// leaves other errors as errors.
func serverFailure(err error) (model.Result, error) {
	var serverError *pgconn.PgError
	if errors.As(err, &serverError) {
		return model.Result{SQLSTATE: model.SQLSTATE(serverError.Code)}, nil
	}
	return model.Result{}, err
}

// settingsQuery sets the job's timeouts and session settings in one
// statement, as text parameters, so values are never spliced into SQL.
func settingsQuery(settings []model.Setting, statementTimeout, lockTimeout time.Duration) model.Query {
	var sql strings.Builder
	sql.WriteString("SELECT set_config('statement_timeout', $1, true), set_config('lock_timeout', $2, true)")
	params := [][]byte{
		fmt.Appendf(nil, "%dms", max(statementTimeout.Milliseconds(), 1)),
		fmt.Appendf(nil, "%dms", max(lockTimeout.Milliseconds(), 1)),
	}
	for _, setting := range settings {
		fmt.Fprintf(&sql, ", set_config($%d, $%d, true)", len(params)+1, len(params)+2)
		params = append(params, []byte(setting.Name), []byte(setting.Value))
	}
	return model.Query{SQL: sql.String(), Params: params}
}
