// Package sqlconn is a single Postgres connection for the proxy's own
// queries (catalog loads, WAL samples, progress polls and preflight), with
// text parameters and text results. It connects on first use and again
// after a connection failure, so its callers never manage the connection.
//
// A Conn runs one query at a time; concurrent callers wait their turn.
package sqlconn

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hrbn/understudy/internal/model"
)

// Row is one result row: one value per column, with nil for NULL.
type Row [][]byte

// Conn is a lazily connected, reconnecting connection.
type Conn struct {
	dsn string

	mutex      sync.Mutex
	connection *pgconn.PgConn
}

// New returns a connection to dsn. It doesn't connect until the first query.
func New(dsn string) *Conn {
	return &Conn{dsn: dsn}
}

// QueryRows runs one statement with text parameters and returns its rows.
func (c *Conn) QueryRows(ctx context.Context, sql string, params ...string) ([]Row, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	connection, err := c.connectLocked(ctx)
	if err != nil {
		return nil, err
	}
	values := make([][]byte, len(params))
	for i, param := range params {
		values[i] = []byte(param)
	}
	result := connection.ExecParams(ctx, sql, values, nil, nil, nil).Read()
	if result.Err != nil {
		c.closeIfBrokenLocked(ctx, result.Err)
		return nil, result.Err
	}
	rows := make([]Row, len(result.Rows))
	for i, row := range result.Rows {
		rows[i] = make(Row, len(row))
		for j, value := range row {
			if value != nil {
				rows[i][j] = append([]byte{}, value...)
			}
		}
	}
	return rows, nil
}

// QueryValue runs a query that returns at most one value. isPresent is false
// when it returns no row or NULL.
func (c *Conn) QueryValue(ctx context.Context, sql string, params ...string) (value string, isPresent bool, err error) {
	rows, err := c.QueryRows(ctx, sql, params...)
	if err != nil {
		return "", false, err
	}
	if len(rows) == 0 || len(rows[0]) == 0 || rows[0][0] == nil {
		return "", false, nil
	}
	return string(rows[0][0]), true, nil
}

// Exec runs one or more statements and discards their results.
func (c *Conn) Exec(ctx context.Context, sql string) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	connection, err := c.connectLocked(ctx)
	if err != nil {
		return err
	}
	_, err = connection.Exec(ctx, sql).ReadAll()
	if err != nil {
		c.closeIfBrokenLocked(ctx, err)
	}
	return err
}

// CurrentInsertLSN reads pg_current_wal_insert_lsn(), for the WAL sampler.
func (c *Conn) CurrentInsertLSN(ctx context.Context) (model.LSN, error) {
	value, isPresent, err := c.QueryValue(ctx, "SELECT pg_current_wal_insert_lsn()::text")
	if err != nil {
		return 0, err
	}
	if !isPresent {
		return 0, errors.New("sqlconn: pg_current_wal_insert_lsn() returned NULL")
	}
	return model.ParseLSN(value)
}

// Close closes the connection, if one is open.
func (c *Conn) Close(ctx context.Context) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.connection == nil {
		return nil
	}
	err := c.connection.Close(ctx)
	c.connection = nil
	return err
}

func (c *Conn) connectLocked(ctx context.Context) (*pgconn.PgConn, error) {
	if c.connection != nil && !c.connection.IsClosed() {
		return c.connection, nil
	}
	connection, err := pgconn.Connect(ctx, c.dsn)
	if err != nil {
		return nil, fmt.Errorf("sqlconn: connect: %w", err)
	}
	c.connection = connection
	return connection, nil
}

// closeIfBrokenLocked drops the connection after an error that leaves it
// unusable, such as a context deadline in the middle of a query or a lost
// connection, so the next query reconnects. A server error (a
// *pgconn.PgError) leaves the connection usable.
func (c *Conn) closeIfBrokenLocked(ctx context.Context, err error) {
	if c.connection == nil {
		return
	}
	var serverError *pgconn.PgError
	if errors.As(err, &serverError) && !c.connection.IsClosed() {
		return
	}
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	_ = c.connection.Close(closeCtx)
	c.connection = nil
}
