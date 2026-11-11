// Package preflight checks, before the proxy accepts clients, that the
// primary, the publication, the subscription and the proxy's roles are set
// up so shadow results can be trusted. During the run it watches the
// subscription and holds the shadow breaker open while a table resyncs.
package preflight

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/sqlconn"
	"github.com/hrbn/understudy/internal/telemetry"
)

// Status is a check's result.
type Status uint8

const (
	// Pass means the check found nothing wrong.
	Pass Status = iota + 1
	// Warn means the run can go on, and the report shows the warning.
	Warn
	// Fail means the check stops startup.
	Fail
)

func (s Status) String() string {
	switch s {
	case Pass:
		return "pass"
	case Warn:
		return "warn"
	case Fail:
		return "fail"
	}
	return "invalid"
}

// Check is one preflight check's result.
type Check struct {
	Name    string
	Status  Status
	Message string
}

// Querier runs the checks' queries.
type Querier interface {
	QueryRows(ctx context.Context, sql string, params ...string) ([]sqlconn.Row, error)
}

// RoleConnector opens a new connection as one of the proxy's roles, for
// the write checks. The caller closes it.
type RoleConnector func(dsn string) RoleConn

// RoleConn is a connection the write check can run statements on.
type RoleConn interface {
	Querier
	Exec(ctx context.Context, sql string) error
	Close(ctx context.Context) error
}

// Config holds what preflight needs from the config.
type Config struct {
	Publication      string
	Subscription     string
	RecheckDSN       string
	ShadowDSN        string
	SubscriptionPoll time.Duration
	QueryTimeout     time.Duration
}

// Preflight runs the startup checks and the subscription watch.
type Preflight struct {
	config        Config
	primary       Querier
	shadowCatalog Querier
	connect       RoleConnector
	breaker       model.BreakerReporter
	health        model.RunHealth
	clock         model.Clock
	logger        *slog.Logger
	metrics       *telemetry.Metrics

	mutex sync.Mutex
	// isHolding is set while preflight holds the breaker Tripped.
	isHolding bool
	// baselineErrors is apply_error_count when the run started.
	baselineErrors int64
	hasBaseline    bool
}

// New returns a Preflight. primary is a connection to the primary under the
// catalog role; shadowCatalog one to the shadow under the shadow catalog
// role.
func New(config Config, primary, shadowCatalog Querier, connect RoleConnector, breaker model.BreakerReporter,
	health model.RunHealth, clock model.Clock, logger *slog.Logger, metrics *telemetry.Metrics,
) *Preflight {
	if connect == nil {
		connect = func(dsn string) RoleConn { return sqlconn.New(dsn) }
	}
	return &Preflight{
		config: config, primary: primary, shadowCatalog: shadowCatalog, connect: connect, breaker: breaker,
		health: health, clock: clock, logger: logger, metrics: metrics,
	}
}

// ErrPrimaryCheckFailed wraps the failed primary checks.
var ErrPrimaryCheckFailed = errors.New("preflight: a primary check failed")

// Run is lifecycle's Preflight step. Primary failures return an error,
// which stops startup with exit code 1. Warnings go to the run's health.
// Shadow failures don't block clients: they hold the breaker Tripped until
// the subscription watch sees the shadow ready.
func (p *Preflight) Run(ctx context.Context) error {
	checks := p.CheckPrimary(ctx)
	var failures []string
	for _, check := range checks {
		p.logCheck(ctx, check)
		switch check.Status {
		case Fail:
			failures = append(failures, check.Name+": "+check.Message)
		case Warn:
			p.health.AddWarning(check.Name + ": " + check.Message)
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("%w: %s", ErrPrimaryCheckFailed, strings.Join(failures, "; "))
	}
	if err := p.ShadowReady(ctx); err != nil {
		p.logger.Warn("shadow not ready; shadowing starts once it is", "error", err)
		p.hold(err.Error())
	}
	return nil
}

func (p *Preflight) logCheck(ctx context.Context, check Check) {
	level := slog.LevelInfo
	switch check.Status {
	case Warn:
		level = slog.LevelWarn
	case Fail:
		level = slog.LevelError
	}
	p.logger.Log(ctx, level, "preflight", "check", check.Name, "status", check.Status.String(), "detail", check.Message)
}

// CheckPrimary runs the checks on the primary.
func (p *Preflight) CheckPrimary(ctx context.Context) []Check {
	checks := []Check{
		p.checkWALLevel(ctx),
		p.checkPublication(ctx),
		p.checkReplicaIdentity(ctx),
		p.checkSlotKeepSize(ctx),
		p.checkSynchronousStandbys(ctx),
	}
	checks = append(checks, checkCannotWrite(ctx, "recheck role", p.connect(p.config.RecheckDSN), p.primary,
		p.config.Publication, p.config.QueryTimeout))
	return checks
}

// ShadowReady runs the shadow checks: the subscription is enabled with
// every table ready, and the shadow role can't write. It's admission's
// ReadyCheck before half-open.
func (p *Preflight) ShadowReady(ctx context.Context) error {
	if check := p.checkSubscription(ctx); check.Status == Fail {
		return errors.New(check.Message)
	}
	check := checkCannotWrite(ctx, "shadow role", p.connect(p.config.ShadowDSN), p.primary, p.config.Publication, p.config.QueryTimeout)
	if check.Status == Fail {
		return errors.New(check.Message)
	}
	return nil
}

// Watch polls the subscription every preflight.subscription_poll until ctx
// ends. An apply error or a missing apply worker is reported through
// RunHealth; a subscription that is disabled, unreachable or has a table
// that isn't ready holds the breaker Tripped until it recovers. Releasing
// the hold only ends the open period early: admission still runs
// ShadowReady, with the role check, before half-open.
func (p *Preflight) Watch(ctx context.Context) {
	for {
		p.pollSubscription(ctx)
		timer := p.clock.NewTimer(p.config.SubscriptionPoll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
		}
	}
}

func (p *Preflight) pollSubscription(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, p.config.QueryTimeout)
	defer cancel()
	isFailing := false
	if errorCount, err := p.applyErrorCount(ctx); err == nil {
		p.mutex.Lock()
		if !p.hasBaseline {
			p.baselineErrors, p.hasBaseline = errorCount, true
		}
		isFailing = errorCount > p.baselineErrors
		p.mutex.Unlock()
		if p.metrics != nil {
			p.metrics.SubscriptionErrors.Set(float64(errorCount))
		}
	}
	isWorkerUp, err := p.isApplyWorkerUp(ctx)
	if err == nil {
		isFailing = isFailing || !isWorkerUp
		if p.metrics != nil {
			p.metrics.SubscriptionWorker.Set(boolGauge(isWorkerUp))
		}
	}
	p.health.SetSubscriptionError(isFailing)

	// Only the subscription: the role check opens a connection and runs a
	// failing INSERT, which would log an error on the shadow every poll. It
	// runs at startup and in ShadowReady before each half-open.
	if check := p.checkSubscription(ctx); check.Status == Fail {
		p.hold(check.Message)
		return
	}
	p.mutex.Lock()
	wasHolding := p.isHolding
	p.isHolding = false
	p.mutex.Unlock()
	if wasHolding {
		p.breaker.Release("the shadow checks pass")
	}
}

func (p *Preflight) hold(reason string) {
	p.mutex.Lock()
	wasHolding := p.isHolding
	p.isHolding = true
	p.mutex.Unlock()
	if !wasHolding {
		p.breaker.ForceTrip(reason)
	}
}

func boolGauge(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

func (p *Preflight) query(ctx context.Context, querier Querier, sql string, params ...string) ([]sqlconn.Row, error) {
	ctx, cancel := context.WithTimeout(ctx, p.config.QueryTimeout)
	defer cancel()
	return querier.QueryRows(ctx, sql, params...)
}

func (p *Preflight) setting(ctx context.Context, name string) (string, error) {
	rows, err := p.query(ctx, p.primary, "SELECT current_setting($1)", name)
	if err != nil {
		return "", err
	}
	if len(rows) != 1 || len(rows[0]) != 1 {
		return "", fmt.Errorf("current_setting(%s) returned no value", name)
	}
	return string(rows[0][0]), nil
}

func (p *Preflight) checkWALLevel(ctx context.Context) Check {
	const name = "wal_level"
	value, err := p.setting(ctx, "wal_level")
	switch {
	case err != nil:
		return Check{name, Fail, err.Error()}
	case value != "logical":
		return Check{name, Fail, fmt.Sprintf("wal_level is %s; logical replication needs logical", value)}
	}
	return Check{name, Pass, "logical"}
}

func (p *Preflight) checkPublication(ctx context.Context) Check {
	const name = "publication"
	rows, err := p.query(ctx, p.primary,
		"SELECT pubinsert, pubupdate, pubdelete, pubtruncate FROM pg_catalog.pg_publication WHERE pubname = $1",
		p.config.Publication)
	switch {
	case err != nil:
		return Check{name, Fail, err.Error()}
	case len(rows) == 0:
		return Check{name, Fail, fmt.Sprintf("publication %q doesn't exist", p.config.Publication)}
	}
	var missing []string
	for i, action := range []string{"insert", "update", "delete", "truncate"} {
		if string(rows[0][i]) != "t" {
			missing = append(missing, action)
		}
	}
	if len(missing) > 0 {
		return Check{name, Fail, fmt.Sprintf("publication %q doesn't publish %s, so the shadow would drift",
			p.config.Publication, strings.Join(missing, ", "))}
	}
	return Check{name, Pass, "publishes insert, update, delete and truncate"}
}

// replicaIdentityQuery lists published tables that can't replicate UPDATE
// or DELETE: replica identity nothing, or default without a primary key.
const replicaIdentityQuery = `
SELECT format('%I.%I', n.nspname, c.relname)
FROM pg_catalog.pg_publication p
JOIN pg_catalog.pg_publication_tables t ON t.pubname = p.pubname
JOIN pg_catalog.pg_namespace n ON n.nspname = t.schemaname
JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.tablename
WHERE p.pubname = $1 AND (p.pubupdate OR p.pubdelete)
  AND (c.relreplident = 'n'
       OR (c.relreplident = 'd' AND NOT EXISTS (
             SELECT FROM pg_catalog.pg_index i WHERE i.indrelid = c.oid AND i.indisprimary)))
ORDER BY 1`

func (p *Preflight) checkReplicaIdentity(ctx context.Context) Check {
	const name = "replica identity"
	rows, err := p.query(ctx, p.primary, replicaIdentityQuery, p.config.Publication)
	if err != nil {
		return Check{name, Fail, err.Error()}
	}
	if len(rows) > 0 {
		var tables []string
		for _, row := range rows {
			tables = append(tables, string(row[0]))
		}
		return Check{name, Fail, "published tables without a replica identity: " + strings.Join(tables, ", ")}
	}
	return Check{name, Pass, "every published table has one"}
}

func (p *Preflight) checkSlotKeepSize(ctx context.Context) Check {
	const name = "max_slot_wal_keep_size"
	value, err := p.setting(ctx, "max_slot_wal_keep_size")
	switch {
	case err != nil:
		return Check{name, Warn, err.Error()}
	case value == "-1":
		return Check{name, Warn, "not set: a stalled subscription keeps WAL on the primary without limit"}
	}
	return Check{name, Pass, value}
}

func (p *Preflight) checkSynchronousStandbys(ctx context.Context) Check {
	const name = "synchronous_standby_names"
	value, err := p.setting(ctx, "synchronous_standby_names")
	switch {
	case err != nil:
		return Check{name, Warn, err.Error()}
	case value != "":
		return Check{name, Warn, "synchronous replication is in use; v1's one-round recheck doesn't cover it, so confirmed mismatches may include lag"}
	}
	return Check{name, Pass, "empty"}
}

func (p *Preflight) checkSubscription(ctx context.Context) Check {
	const name = "subscription"
	rows, err := p.query(ctx, p.shadowCatalog,
		"SELECT subenabled FROM pg_catalog.pg_subscription WHERE subname = $1", p.config.Subscription)
	switch {
	case err != nil:
		return Check{name, Fail, "shadow unreachable: " + err.Error()}
	case len(rows) == 0:
		return Check{name, Fail, fmt.Sprintf("subscription %q doesn't exist on the shadow", p.config.Subscription)}
	case string(rows[0][0]) != "t":
		return Check{name, Fail, fmt.Sprintf("subscription %q is disabled", p.config.Subscription)}
	}
	rows, err = p.query(ctx, p.shadowCatalog, `
SELECT count(*) FROM pg_catalog.pg_subscription_rel r
JOIN pg_catalog.pg_subscription s ON s.oid = r.srsubid
WHERE s.subname = $1 AND r.srsubstate <> 'r'`, p.config.Subscription)
	if err != nil {
		return Check{name, Fail, err.Error()}
	}
	if count := string(rows[0][0]); count != "0" {
		return Check{name, Fail, count + " subscribed tables aren't in state r (ready)"}
	}
	return Check{name, Pass, "enabled, every table ready"}
}

func (p *Preflight) applyErrorCount(ctx context.Context) (int64, error) {
	rows, err := p.shadowCatalog.QueryRows(ctx,
		"SELECT apply_error_count FROM pg_catalog.pg_stat_subscription_stats WHERE subname = $1", p.config.Subscription)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, errors.New("no subscription stats")
	}
	return strconv.ParseInt(string(rows[0][0]), 10, 64)
}

func (p *Preflight) isApplyWorkerUp(ctx context.Context) (bool, error) {
	rows, err := p.shadowCatalog.QueryRows(ctx,
		"SELECT count(*) FROM pg_catalog.pg_stat_subscription WHERE subname = $1 AND relid IS NULL AND pid IS NOT NULL",
		p.config.Subscription)
	if err != nil {
		return false, err
	}
	return len(rows) == 1 && string(rows[0][0]) != "0", nil
}

// roleQuery reads the attributes and memberships that would let a role
// write.
const roleQuery = `
SELECT r.rolsuper, r.rolbypassrls,
       pg_has_role(current_user, 'pg_write_all_data', 'MEMBER'),
       pg_has_role(current_user, 'pg_signal_backend', 'MEMBER'),
       current_setting('default_transaction_read_only')
FROM pg_catalog.pg_roles r WHERE r.rolname = current_user`

// writableQuery lists the tables in $1 the role can change, through a
// table grant or a column grant. A table that doesn't exist on this server
// is left out.
const writableQuery = `
SELECT name FROM unnest($1::text[]) AS name
WHERE to_regclass(name) IS NOT NULL AND (
  has_any_column_privilege(name, 'INSERT') OR has_any_column_privilege(name, 'UPDATE') OR
  has_table_privilege(name, 'DELETE') OR has_table_privilege(name, 'TRUNCATE'))
ORDER BY 1`

// checkCannotWrite is the G5 check for one role, from a new connection as
// that role: no write attribute, membership or privilege, read-only by
// default, and an INSERT into a published table fails with 42501. The
// published tables are listed through primary, because the shadow has no
// publication.
func checkCannotWrite(ctx context.Context, name string, connection RoleConn, primary Querier, publication string, timeout time.Duration) Check {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	defer func() { _ = connection.Close(context.WithoutCancel(ctx)) }()

	rows, err := connection.QueryRows(ctx, roleQuery)
	if err != nil {
		return Check{name, Fail, "can't connect: " + err.Error()}
	}
	if len(rows) != 1 {
		return Check{name, Fail, "role not found"}
	}
	attributes := rows[0]
	for i, problem := range []string{"is a superuser", "bypasses row-level security", "is a member of pg_write_all_data", "is a member of pg_signal_backend"} {
		if string(attributes[i]) == "t" {
			return Check{name, Fail, problem}
		}
	}
	if string(attributes[4]) != "on" {
		return Check{name, Fail, "default_transaction_read_only is off"}
	}

	tables, err := primary.QueryRows(ctx,
		"SELECT format('%I.%I', schemaname, tablename) FROM pg_catalog.pg_publication_tables WHERE pubname = $1 ORDER BY 1",
		publication)
	if err != nil {
		return Check{name, Fail, err.Error()}
	}
	var names []string
	for _, row := range tables {
		names = append(names, string(row[0]))
	}
	writable, err := connection.QueryRows(ctx, writableQuery, textArray(names))
	switch {
	case err != nil:
		return Check{name, Fail, err.Error()}
	case len(writable) > 0:
		return Check{name, Fail, "can write " + string(writable[0][0])}
	case len(names) == 0:
		return Check{name, Pass, "read-only; the publication has no table to test an INSERT on"}
	}
	table := names[0]
	if err := connection.Exec(ctx, "BEGIN READ WRITE"); err != nil {
		return Check{name, Fail, err.Error()}
	}
	insertErr := connection.Exec(ctx, "INSERT INTO "+table+" DEFAULT VALUES")
	if err := connection.Exec(ctx, "ROLLBACK"); err != nil {
		return Check{name, Fail, err.Error()}
	}
	if code := sqlstateOf(insertErr); code != "42501" {
		if insertErr == nil {
			return Check{name, Fail, "an INSERT into " + table + " succeeded"}
		}
		return Check{name, Fail, fmt.Sprintf("an INSERT into %s failed with %s, not 42501: %v", table, code, insertErr)}
	}
	return Check{name, Pass, "read-only, and an INSERT into " + table + " fails with 42501"}
}

// textArray writes values as a Postgres text array literal.
func textArray(values []string) string {
	var literal strings.Builder
	literal.WriteByte('{')
	for i, value := range values {
		if i > 0 {
			literal.WriteByte(',')
		}
		literal.WriteByte('"')
		literal.WriteString(strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(value))
		literal.WriteByte('"')
	}
	literal.WriteByte('}')
	return literal.String()
}

func sqlstateOf(err error) string {
	var serverError *pgconn.PgError
	if errors.As(err, &serverError) {
		return serverError.Code
	}
	return ""
}
