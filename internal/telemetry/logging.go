package telemetry

import (
	"context"
	"errors"
	"io"
	"log/slog"

	"github.com/jackc/pgx/v5/pgconn"
)

// forbiddenKeys are attribute names whose values are client data. They're
// dropped at any depth, whatever their value.
var forbiddenKeys = map[string]bool{"params": true, "rows": true, "values": true}

// sqlKeys may only carry a NormalizedSQL value; raw SQL holds literals.
var sqlKeys = map[string]bool{"sql": true, "query": true, "statement": true}

// NormalizedSQL is SQL with its literals masked, the only form in which SQL
// is logged.
type NormalizedSQL string

// PgErrorSummary is the part of a Postgres error that's safe to log.
// Messages and details can carry row values: a unique violation's detail
// names the duplicate key.
type PgErrorSummary struct {
	SQLSTATE string
	Severity string
}

// LogValue renders the summary as a group.
func (s PgErrorSummary) LogValue() slog.Value {
	return slog.GroupValue(slog.String("sqlstate", s.SQLSTATE), slog.String("severity", s.Severity))
}

// SummarizeError returns a PgErrorSummary for an error that wraps a
// *pgconn.PgError, and the error unchanged otherwise.
func SummarizeError(err error) any {
	var serverError *pgconn.PgError
	if errors.As(err, &serverError) {
		return PgErrorSummary{SQLSTATE: serverError.Code, Severity: serverError.Severity}
	}
	return err
}

// NewLogger returns a JSON logger behind the redacting handler.
func NewLogger(destination io.Writer, level slog.Level) *slog.Logger {
	return slog.New(&RedactingHandler{inner: slog.NewJSONHandler(destination, &slog.HandlerOptions{Level: level})})
}

// RedactingHandler drops attributes that could hold client data before the
// inner handler sees them.
type RedactingHandler struct {
	inner slog.Handler
}

// NewRedactingHandler wraps inner.
func NewRedactingHandler(inner slog.Handler) *RedactingHandler {
	return &RedactingHandler{inner: inner}
}

// Enabled defers to the inner handler.
func (h *RedactingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

// Handle copies the record with its attributes redacted.
func (h *RedactingHandler) Handle(ctx context.Context, record slog.Record) error {
	redacted := slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
	record.Attrs(func(attribute slog.Attr) bool {
		if kept, ok := redact(attribute); ok {
			redacted.AddAttrs(kept)
		}
		return true
	})
	return h.inner.Handle(ctx, redacted)
}

// WithAttrs redacts attributes added to a derived logger.
func (h *RedactingHandler) WithAttrs(attributes []slog.Attr) slog.Handler {
	return &RedactingHandler{inner: h.inner.WithAttrs(redactAll(attributes))}
}

// WithGroup defers to the inner handler; attributes in the group are
// redacted as they're added.
func (h *RedactingHandler) WithGroup(name string) slog.Handler {
	return &RedactingHandler{inner: h.inner.WithGroup(name)}
}

func redactAll(attributes []slog.Attr) []slog.Attr {
	kept := make([]slog.Attr, 0, len(attributes))
	for _, attribute := range attributes {
		if redacted, ok := redact(attribute); ok {
			kept = append(kept, redacted)
		}
	}
	return kept
}

func redact(attribute slog.Attr) (slog.Attr, bool) {
	if forbiddenKeys[attribute.Key] {
		return slog.Attr{}, false
	}
	value := attribute.Value.Resolve()
	if value.Kind() == slog.KindGroup {
		kept := redactAll(value.Group())
		if len(kept) == 0 {
			return slog.Attr{}, false
		}
		return slog.Attr{Key: attribute.Key, Value: slog.GroupValue(kept...)}, true
	}
	if value.Kind() == slog.KindAny {
		if err, isError := value.Any().(error); isError {
			if summary, isSummary := SummarizeError(err).(PgErrorSummary); isSummary {
				return slog.Attr{Key: attribute.Key, Value: summary.LogValue()}, true
			}
		}
	}
	if sqlKeys[attribute.Key] {
		if _, isNormalized := value.Any().(NormalizedSQL); !isNormalized {
			return slog.Attr{}, false
		}
	}
	return slog.Attr{Key: attribute.Key, Value: value}, true
}

// WithSession adds the session ID to every record.
func WithSession(logger *slog.Logger, sessionID uint64) *slog.Logger {
	return logger.With("session_id", sessionID)
}

// WithJob adds the shadow-path identifiers to every record.
func WithJob(logger *slog.Logger, sessionID, jobID uint64, shape, stage string) *slog.Logger {
	return logger.With("session_id", sessionID, "job_id", jobID, "shape", shape, "stage", stage)
}
