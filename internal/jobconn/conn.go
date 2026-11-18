// Package jobconn runs the proxy's job transaction on one Postgres
// connection: BEGIN READ ONLY, one set_config statement for the timeouts and
// the session's settings, the statement, then COMMIT. The shadow workers run
// it on the shadow and the recheck pool on the primary, so the two sides of
// a comparison always run the statement the same way.
package jobconn

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hrbn/understudy/internal/digest"
	"github.com/hrbn/understudy/internal/model"
)

const closeTimeout = time.Second

// Conn is one job connection. Exec runs a
// statement with no result; a server error comes back as a *pgconn.PgError.
// Query runs a statement with the extended protocol and hashes its result:
// a server error sets Result.SQLSTATE, and an error return means the
// connection can't be trusted any more.
type Conn interface {
	Exec(ctx context.Context, sql string) error
	Query(ctx context.Context, query model.Query) (model.Result, error)
	// Ping checks the connection with one round trip.
	Ping(ctx context.Context) error
	Close() error
}

// Dialer opens a connection under the role the caller chose.
type Dialer func(ctx context.Context) (Conn, error)

// ResultLimits are the compare.* settings a result needs.
type ResultLimits struct {
	CanonicalMaxValueBytes int
	// ExampleBytes bounds the rows kept for a mismatch example.
	ExampleBytes int
}

// PgDialer returns a Dialer that connects with pgconn.
func PgDialer(connString string, limits ResultLimits, clock model.Clock) Dialer {
	return func(ctx context.Context) (Conn, error) {
		connection, err := pgconn.Connect(ctx, connString)
		if err != nil {
			return nil, err
		}
		return &pgConnection{connection: connection, limits: limits, clock: clock}, nil
	}
}

type pgConnection struct {
	connection *pgconn.PgConn
	limits     ResultLimits
	clock      model.Clock
}

func (c *pgConnection) Exec(ctx context.Context, sql string) error {
	_, err := c.connection.Exec(ctx, sql).ReadAll()
	return err
}

func (c *pgConnection) Ping(ctx context.Context) error {
	return c.connection.Ping(ctx)
}

func (c *pgConnection) Query(ctx context.Context, query model.Query) (model.Result, error) {
	started := c.clock.Now()
	reader := c.connection.ExecParams(ctx, query.SQL, query.Params, query.ParamOIDs, query.ParamFormats, query.ResultFormats)
	hasher := digest.Acquire(c.limits.CanonicalMaxValueBytes)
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
		if keptBytes+rowBytes > c.limits.ExampleBytes {
			result.Truncated = true
			continue
		}
		keptBytes += rowBytes
		result.Rows = append(result.Rows, copyRow(values))
	}
	_, err := reader.Close()
	result.Completed = c.clock.Now()
	result.Duration = result.Completed.Sub(started)
	result.Digest = hasher.End()
	var serverError *pgconn.PgError
	switch {
	case err == nil:
		return result, nil
	case errors.As(err, &serverError):
		return model.Result{SQLSTATE: model.SQLSTATE(serverError.Code), Duration: result.Duration, Completed: result.Completed}, nil
	}
	return model.Result{}, err
}

func (c *pgConnection) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()
	return c.connection.Close(ctx)
}

func columnsOf(fields []pgconn.FieldDescription) []model.Column {
	columns := make([]model.Column, len(fields))
	for i, field := range fields {
		columns[i] = model.Column{
			Name: field.Name, TableOID: field.TableOID, AttributeNumber: field.TableAttributeNumber,
			TypeOID: field.DataTypeOID, TypeModifier: field.TypeModifier, Format: field.Format,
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
