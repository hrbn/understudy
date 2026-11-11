package wal

import (
	"context"
	"fmt"

	"github.com/hrbn/understudy/internal/model"
)

// ValueQuerier runs a query that returns at most one value, with text
// parameters. isPresent is false when the query returns no row or NULL.
type ValueQuerier interface {
	QueryValue(ctx context.Context, sql string, params ...string) (value string, isPresent bool, err error)
}

// SubscriptionSource is the progress source milestone 0 chose: the apply
// worker's latest_end_lsn from pg_stat_subscription, read on the shadow as
// understudy_catalog. It costs the primary nothing.
//
// latest_end_lsn is the WAL end position the publisher's walsender reported
// in its last keepalive. The apply worker handles messages in order, so by
// the time it handles a keepalive it has applied every transaction before
// that position. The milestone 0 harness checks that the value is never
// ahead of what the shadow can read (checkNeverAhead in
// test/integration/recheck_test.go).
type SubscriptionSource struct {
	querier      ValueQuerier
	subscription string
	query        string
}

// MinShadowVersionNum is the oldest shadow version the source supports.
const MinShadowVersionNum = 150000

// NewSubscriptionSource returns a source for the named subscription. The
// query depends on the shadow's server_version_num: only the apply worker's
// row counts, and on Postgres 16 and later the filter also leaves out
// parallel apply workers, which Postgres 15 doesn't have.
func NewSubscriptionSource(querier ValueQuerier, subscription string, shadowVersionNum int) (*SubscriptionSource, error) {
	if shadowVersionNum < MinShadowVersionNum {
		return nil, fmt.Errorf("wal: shadow version %d is older than Postgres 15", shadowVersionNum)
	}
	return &SubscriptionSource{
		querier:      querier,
		subscription: subscription,
		query:        subscriptionQuery(shadowVersionNum),
	}, nil
}

func subscriptionQuery(shadowVersionNum int) string {
	filter := "leader_pid IS NULL AND relid IS NULL"
	if shadowVersionNum < 160000 {
		filter = "relid IS NULL"
	}
	return "SELECT latest_end_lsn::text FROM pg_stat_subscription WHERE subname = $1 AND " + filter
}

// Applied returns the apply worker's latest_end_lsn. It returns
// ErrNoProgress when the worker's row is missing or the value is NULL, as
// while the subscription is disabled or its worker restarts.
func (s *SubscriptionSource) Applied(ctx context.Context) (model.LSN, error) {
	value, isPresent, err := s.querier.QueryValue(ctx, s.query, s.subscription)
	if err != nil {
		return 0, err
	}
	if !isPresent {
		return 0, ErrNoProgress
	}
	return model.ParseLSN(value)
}
