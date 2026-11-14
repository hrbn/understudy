package jobconn

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hrbn/understudy/internal/model"
)

const (
	beginJob    = "BEGIN READ ONLY ISOLATION LEVEL READ COMMITTED"
	commitJob   = "COMMIT"
	rollbackJob = "ROLLBACK"
)

// Timeouts are the server-side limits set inside the job transaction.
type Timeouts struct {
	Statement time.Duration
	Lock      time.Duration
}

// Run runs the job transaction from the design (Shadow jobs, gate and
// workers). A server error anywhere in it is the job's SQLSTATE; an error
// return means the connection must be replaced. The caller sets the
// client-side deadline on ctx.
func Run(ctx context.Context, connection Conn, query model.Query, timeouts Timeouts) (model.Result, error) {
	if failed, err := serverFailure(connection.Exec(ctx, beginJob)); err != nil || failed.SQLSTATE.Failed() {
		return failed, err
	}
	settings, err := connection.Query(ctx, settingsQuery(query.Settings, timeouts.Statement, timeouts.Lock))
	if err != nil {
		return model.Result{}, err
	}
	if settings.SQLSTATE.Failed() {
		return rollback(ctx, connection, settings)
	}
	result, err := connection.Query(ctx, query)
	if err != nil {
		return model.Result{}, err
	}
	if result.SQLSTATE.Failed() {
		return rollback(ctx, connection, result)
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

func rollback(ctx context.Context, connection Conn, failed model.Result) (model.Result, error) {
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
