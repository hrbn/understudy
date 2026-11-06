package telemetry

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func logOne(t *testing.T, write func(*slog.Logger)) map[string]any {
	t.Helper()
	var output bytes.Buffer
	write(NewLogger(&output, slog.LevelDebug))
	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatalf("log output %q: %v", output.String(), err)
	}
	return record
}

func TestForbiddenAttributesAreDropped(t *testing.T) {
	record := logOne(t, func(logger *slog.Logger) {
		logger.With("rows", "derived").Info("message",
			"params", []string{"secret"},
			"values", "secret",
			"kept", 1,
			slog.Group("job", "rows", "secret", "stage", "gate", slog.Group("inner", "params", "secret", "depth", 2)),
			slog.Group("only_forbidden", "values", "secret"),
		)
	})
	text := fmt.Sprint(record)
	if strings.Contains(text, "secret") || strings.Contains(text, "derived") {
		t.Fatalf("a forbidden attribute was logged: %v", record)
	}
	job := record["job"].(map[string]any)
	if job["stage"] != "gate" || job["inner"].(map[string]any)["depth"] != float64(2) {
		t.Fatalf("allowed attributes inside groups were lost: %v", record)
	}
	if record["kept"] != float64(1) {
		t.Fatalf("an allowed attribute was dropped: %v", record)
	}
	if _, exists := record["only_forbidden"]; exists {
		t.Errorf("an emptied group was kept")
	}
}

func TestSQLOnlyWhenNormalized(t *testing.T) {
	record := logOne(t, func(logger *slog.Logger) {
		logger.Info("message", "sql", "SELECT * FROM users WHERE email = 'a@b.c'", "query", NormalizedSQL("SELECT * FROM users WHERE email = $1"))
	})
	if _, exists := record["sql"]; exists {
		t.Errorf("raw SQL was logged: %v", record)
	}
	if record["query"] != "SELECT * FROM users WHERE email = $1" {
		t.Errorf("normalized SQL was dropped: %v", record)
	}
}

func TestUniqueViolationLogsOnlyItsSQLSTATE(t *testing.T) {
	violation := &pgconn.PgError{
		Severity: "ERROR", Code: "23505",
		Message: `duplicate key value violates unique constraint "users_email_key"`,
		Detail:  `Key (email)=(alice@example.com) already exists.`,
	}
	record := logOne(t, func(logger *slog.Logger) {
		logger.Warn("shadow job failed", "error", fmt.Errorf("shadow: %w", violation))
	})
	text := fmt.Sprint(record)
	if strings.Contains(text, "alice") || strings.Contains(text, "duplicate") {
		t.Fatalf("the error's message or detail was logged: %v", record)
	}
	summary := record["error"].(map[string]any)
	if summary["sqlstate"] != "23505" || summary["severity"] != "ERROR" {
		t.Fatalf("summary = %v", summary)
	}
}

func TestJobHelpers(t *testing.T) {
	record := logOne(t, func(logger *slog.Logger) {
		WithJob(logger, 3, 9, "abc123", "gate").Info("message")
	})
	if record["session_id"] != float64(3) || record["job_id"] != float64(9) || record["shape"] != "abc123" || record["stage"] != "gate" {
		t.Fatalf("record = %v", record)
	}
}
