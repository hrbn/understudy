package testutil

import (
	"context"
	"sync"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hrbn/understudy/internal/model"
)

// FakeShadowConn implements shadow.Conn. It records every statement it
// receives; OnExec and OnQuery decide the answers. A nil hook succeeds
// with an empty result.
type FakeShadowConn struct {
	OnExec  func(sql string) error
	OnQuery func(query model.Query) (model.Result, error)
	OnPing  func() error

	mutex      sync.Mutex
	statements []string
	queries    []model.Query
	isClosed   bool
	pings      int
}

// ServerError returns the error a server reply with this SQLSTATE gives.
func ServerError(code string) error {
	return &pgconn.PgError{Severity: "ERROR", Code: code, Message: "scripted error " + code}
}

// Exec records sql and returns OnExec's answer.
func (c *FakeShadowConn) Exec(_ context.Context, sql string) error {
	c.mutex.Lock()
	c.statements = append(c.statements, sql)
	hook := c.OnExec
	c.mutex.Unlock()
	if hook != nil {
		return hook(sql)
	}
	return nil
}

// Query records the query and returns OnQuery's answer.
func (c *FakeShadowConn) Query(_ context.Context, query model.Query) (model.Result, error) {
	c.mutex.Lock()
	c.statements = append(c.statements, query.SQL)
	c.queries = append(c.queries, query)
	hook := c.OnQuery
	c.mutex.Unlock()
	if hook != nil {
		return hook(query)
	}
	return model.Result{}, nil
}

// Ping returns OnPing's answer and records a ping.
func (c *FakeShadowConn) Ping(context.Context) error {
	c.mutex.Lock()
	c.pings++
	hook := c.OnPing
	c.mutex.Unlock()
	if hook != nil {
		return hook()
	}
	return nil
}

// Pings returns how many times Ping ran.
func (c *FakeShadowConn) Pings() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.pings
}

// Close marks the connection closed.
func (c *FakeShadowConn) Close() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.isClosed = true
	return nil
}

// Statements returns the SQL of every Exec and Query, in order.
func (c *FakeShadowConn) Statements() []string {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return append([]string(nil), c.statements...)
}

// Queries returns every Query call's query.
func (c *FakeShadowConn) Queries() []model.Query {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return append([]model.Query(nil), c.queries...)
}

// IsClosed reports whether Close was called.
func (c *FakeShadowConn) IsClosed() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.isClosed
}
