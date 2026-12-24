package recheck

import (
	"context"
	"log/slog"
	"time"

	"github.com/hrbn/understudy/internal/jobconn"
	"github.com/hrbn/understudy/internal/model"
)

const (
	// unlockAll releases any advisory lock a recheck took. The classifier
	// denies the advisory-lock functions, so this only matters if it missed
	// one; a session-level lock would otherwise outlive the recheck.
	unlockAll = "SELECT pg_advisory_unlock_all()"
	// idleCheckAfter is how long a connection may sit unused before it is
	// pinged; a primary restart or a pooler in front of it closes idle
	// connections without telling the client.
	idleCheckAfter = time.Second
	pingTimeout    = time.Second
	// clientMargin is added to the server-side timeouts for the client-side
	// deadline, so the server's cancellation normally arrives first and the
	// connection stays usable.
	clientMargin = time.Second
)

// Pool runs confirming reads (P2) on the primary under the recheck role. It
// implements PrimaryQuerier. Each read runs the job transaction from jobconn
// (READ ONLY, READ COMMITTED, the session's settings and the timeouts), then
// releases advisory locks. A connection that fails is closed and dialed
// again on its next use.
type Pool struct {
	dialer      jobconn.Dialer
	clock       model.Clock
	lockTimeout time.Duration
	logger      *slog.Logger
	idle        chan *pooledConnection
}

type pooledConnection struct {
	connection jobconn.Conn
	lastUsed   time.Time
}

// NewPool returns a pool of size connections, dialed when first used.
func NewPool(dialer jobconn.Dialer, clock model.Clock, size int, lockTimeout time.Duration, logger *slog.Logger) *Pool {
	pool := &Pool{
		dialer: dialer, clock: clock, lockTimeout: lockTimeout, logger: logger,
		idle: make(chan *pooledConnection, size),
	}
	for range size {
		pool.idle <- &pooledConnection{}
	}
	return pool
}

// Query runs query with the given statement timeout. A server error is the
// result's SQLSTATE; an error return is a connection failure. Either way the
// result's Duration is the time the read took, so the budget is charged for
// failed reads too.
func (p *Pool) Query(ctx context.Context, query model.Query, timeout time.Duration) (model.Result, error) {
	var pooled *pooledConnection
	select {
	case pooled = <-p.idle:
	case <-ctx.Done():
		return model.Result{}, ctx.Err()
	}
	defer func() { p.idle <- pooled }()

	started := p.clock.Now()
	readCtx, cancel := context.WithTimeout(ctx, timeout+p.lockTimeout+clientMargin)
	defer cancel()
	if err := p.prepare(readCtx, pooled); err != nil {
		return p.failed(started), err
	}
	result, err := jobconn.Run(readCtx, pooled.connection, query, jobconn.Timeouts{Statement: timeout, Lock: p.lockTimeout})
	if err == nil {
		err = pooled.connection.Exec(readCtx, unlockAll)
	}
	pooled.lastUsed = p.clock.Now()
	if err != nil {
		p.discard(pooled)
		failed := p.failed(started)
		failed.SQLSTATE = result.SQLSTATE
		return failed, err
	}
	if result.Duration == 0 {
		result.Duration = pooled.lastUsed.Sub(started)
	}
	return result, nil
}

// prepare dials a missing connection and pings one that has been idle.
func (p *Pool) prepare(ctx context.Context, pooled *pooledConnection) error {
	if pooled.connection != nil && p.clock.Now().Sub(pooled.lastUsed) >= idleCheckAfter {
		pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
		err := pooled.connection.Ping(pingCtx)
		cancel()
		if err != nil {
			p.logger.Debug("recheck connection was dead after being idle", "error", err)
			p.discard(pooled)
		}
	}
	if pooled.connection != nil {
		return nil
	}
	connection, err := p.dialer(ctx)
	if err != nil {
		return err
	}
	pooled.connection, pooled.lastUsed = connection, p.clock.Now()
	return nil
}

func (p *Pool) discard(pooled *pooledConnection) {
	if pooled.connection != nil {
		_ = pooled.connection.Close()
		pooled.connection = nil
	}
}

func (p *Pool) failed(started time.Time) model.Result {
	completed := p.clock.Now()
	return model.Result{Duration: completed.Sub(started), Completed: completed}
}

// Close closes the idle connections. It waits for reads in flight to return
// their connections, so the scheduler must be stopped first.
func (p *Pool) Close() {
	for range cap(p.idle) {
		pooled := <-p.idle
		p.discard(pooled)
	}
}
