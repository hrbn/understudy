package wal

import (
	"context"
	"errors"

	"github.com/hrbn/understudy/internal/model"
)

// ErrNoProgress means the progress source has no applied position to report,
// as while the subscription is disabled. The gate treats it as no progress:
// jobs keep waiting and age out, and the breaker isn't told.
var ErrNoProgress = errors.New("wal: progress source has no applied position")

// ProgressSource reports the primary WAL position up to which the shadow has
// applied every transaction. It must never report a position the shadow
// hasn't applied (milestone 0 checks this).
type ProgressSource interface {
	Applied(ctx context.Context) (model.LSN, error)
}
