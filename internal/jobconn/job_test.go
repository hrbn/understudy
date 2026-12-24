package jobconn

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/testutil"
)

var timeouts = Timeouts{Statement: 250 * time.Millisecond, Lock: time.Second}

// settingsSQL is the settings statement for a job with settingCount session
// settings.
func settingsSQL(settingCount int) string {
	settings := make([]model.Setting, settingCount)
	return settingsQuery(settings, timeouts.Statement, timeouts.Lock).SQL
}

func TestRunCommitsAndReturnsTheResult(t *testing.T) {
	connection := &testutil.FakeShadowConn{
		OnQuery: func(model.Query) (model.Result, error) {
			return model.Result{Digest: model.Digest{RowCount: 3}}, nil
		},
	}
	query := model.Query{SQL: "SELECT 1", Settings: []model.Setting{{Name: "TimeZone", Value: "UTC"}}}
	result, err := Run(context.Background(), connection, query, timeouts)
	if err != nil || result.Digest.RowCount != 3 {
		t.Fatalf("Run = %+v, %v", result, err)
	}
	if got, want := connection.Statements(), []string{beginJob, settingsSQL(1), "SELECT 1", commitJob}; !slices.Equal(got, want) {
		t.Errorf("statements %q, want %q", got, want)
	}
	queries := connection.Queries()
	if len(queries) != 2 || queries[1].SQL != "SELECT 1" {
		t.Fatalf("queries %+v, want the settings query then the statement", queries)
	}
	settings := queries[0]
	if !strings.Contains(settings.SQL, "set_config('statement_timeout', $1, true)") || !strings.Contains(settings.SQL, "set_config($3, $4, true)") {
		t.Errorf("settings query %q", settings.SQL)
	}
	wantParams := []string{"250ms", "1000ms", "TimeZone", "UTC"}
	for i, param := range settings.Params {
		if string(param) != wantParams[i] {
			t.Errorf("settings param %d = %q, want %q", i, param, wantParams[i])
		}
	}
}

func TestRunRollsBackAFailedStatement(t *testing.T) {
	calls := 0
	connection := &testutil.FakeShadowConn{
		OnQuery: func(model.Query) (model.Result, error) {
			calls++
			if calls == 2 {
				return model.Result{SQLSTATE: "22012"}, nil
			}
			return model.Result{}, nil
		},
	}
	result, err := Run(context.Background(), connection, model.Query{SQL: "SELECT 1/0"}, timeouts)
	if err != nil || result.SQLSTATE != "22012" {
		t.Fatalf("Run = %+v, %v, want SQLSTATE 22012", result, err)
	}
	if got, want := connection.Statements(), []string{beginJob, settingsSQL(0), "SELECT 1/0", rollbackJob}; !slices.Equal(got, want) {
		t.Errorf("statements %q, want %q", got, want)
	}
}

func TestRunRollsBackAFailedCommit(t *testing.T) {
	connection := &testutil.FakeShadowConn{
		OnExec: func(sql string) error {
			if sql == commitJob {
				return testutil.ServerError("57014")
			}
			return nil
		},
	}
	result, err := Run(context.Background(), connection, model.Query{SQL: "SELECT 1"}, timeouts)
	if err != nil || result.SQLSTATE != "57014" {
		t.Fatalf("Run = %+v, %v, want SQLSTATE 57014", result, err)
	}
	if got, want := connection.Statements(), []string{beginJob, settingsSQL(0), "SELECT 1", commitJob, rollbackJob}; !slices.Equal(got, want) {
		t.Errorf("statements %q, want %q", got, want)
	}
}

func TestRunReportsAConnectionError(t *testing.T) {
	broken := errors.New("connection reset")
	connection := &testutil.FakeShadowConn{OnExec: func(string) error { return broken }}
	if _, err := Run(context.Background(), connection, model.Query{SQL: "SELECT 1"}, timeouts); !errors.Is(err, broken) {
		t.Fatalf("Run error = %v, want %v", err, broken)
	}
}
