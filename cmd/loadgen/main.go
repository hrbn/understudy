// Command loadgen sends the demo's traffic mix to the ledger schema in
// deploy/compose, through the extended protocol. It's the load for the demo
// and for the milestone 3 integration tests.
//
// At the default rate, writes run at 70 a second: 35% of queries, counting
// the INSERT inside each read-before-write transaction.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

type options struct {
	dsn      string
	rate     float64
	clients  int
	duration time.Duration
	seed     uint64
}

func run(args []string, summaryOutput, logOutput io.Writer) int {
	flags := flag.NewFlagSet("loadgen", flag.ContinueOnError)
	flags.SetOutput(logOutput)
	var settings options
	flags.StringVar(&settings.dsn, "dsn", os.Getenv("UNDERSTUDY_LOADGEN_DSN"), "connection string (default $UNDERSTUDY_LOADGEN_DSN)")
	flags.Float64Var(&settings.rate, "rate", 200, "queries per second, across all clients")
	flags.IntVar(&settings.clients, "clients", 8, "number of connections")
	flags.DurationVar(&settings.duration, "duration", 0, "how long to run; 0 runs until SIGINT or SIGTERM")
	flags.Uint64Var(&settings.seed, "seed", 1, "random seed")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	logger := slog.New(slog.NewTextHandler(logOutput, nil))
	if settings.dsn == "" || settings.rate <= 0 || settings.clients <= 0 {
		logger.Error("loadgen needs -dsn, a positive -rate and a positive -clients")
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if settings.duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, settings.duration)
		defer cancel()
	}

	tally, err := generate(ctx, settings, logger)
	if err != nil {
		logger.Error("loadgen failed", "err", err)
		return 1
	}
	if err := json.NewEncoder(summaryOutput).Encode(tally.summary()); err != nil {
		logger.Error("write summary", "err", err)
		return 1
	}
	return 0
}

// generate connects every client and sends queries until ctx ends.
func generate(ctx context.Context, settings options, logger *slog.Logger) (*tally, error) {
	ranges, err := loadRanges(ctx, settings.dsn)
	if err != nil {
		return nil, err
	}
	connections := make([]*pgx.Conn, 0, settings.clients)
	defer func() {
		for _, connection := range connections {
			closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			_ = connection.Close(closeCtx)
			cancel()
		}
	}()
	for range settings.clients {
		connection, err := pgx.Connect(ctx, settings.dsn)
		if err != nil {
			return nil, fmt.Errorf("connect: %w", err)
		}
		connections = append(connections, connection)
	}
	logger.Info("loadgen started", "rate", settings.rate, "clients", settings.clients,
		"accounts", ranges.maxAccount, "entries", ranges.maxEntry)

	counts := newTally()
	interval := time.Duration(float64(settings.clients) * float64(time.Second) / settings.rate)
	var clients sync.WaitGroup
	for index, connection := range connections {
		client := &client{
			connection: connection,
			random:     rand.New(rand.NewPCG(settings.seed, uint64(index))), //nolint:gosec // G404: load, not security.
			ranges:     ranges,
			tally:      counts,
			logger:     logger,
		}
		clients.Go(func() { client.run(ctx, interval) })
	}
	clients.Wait()
	return counts, nil
}

// ranges are the seeded ID ranges and month boundaries queries draw from.
type ranges struct {
	maxAccount int64
	maxEntry   int64
	// monthStarts are the first instants of the last 13 UTC months, oldest
	// first, so month i runs from monthStarts[i] to monthStarts[i+1].
	monthStarts []time.Time
}

func loadRanges(ctx context.Context, dsn string) (ranges, error) {
	connection, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return ranges{}, fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = connection.Close(context.WithoutCancel(ctx)) }()
	var loaded ranges
	err = connection.QueryRow(ctx, "SELECT coalesce(max(id), 0) FROM accounts").Scan(&loaded.maxAccount)
	if err == nil {
		err = connection.QueryRow(ctx, "SELECT coalesce(max(id), 0) FROM entries").Scan(&loaded.maxEntry)
	}
	if err != nil {
		return ranges{}, fmt.Errorf("read ID ranges: %w", err)
	}
	if loaded.maxAccount == 0 || loaded.maxEntry == 0 {
		return ranges{}, errors.New("the ledger is empty: run deploy/compose/setup/seed.sql first")
	}
	loaded.monthStarts = monthStarts(time.Now(), 13)
	return loaded, nil
}

// monthStarts returns the first instant of the count UTC months ending with
// now's month, oldest first.
func monthStarts(now time.Time, count int) []time.Time {
	now = now.UTC()
	current := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	starts := make([]time.Time, count)
	for i := range count {
		starts[i] = current.AddDate(0, i-count+1, 0)
	}
	return starts
}

// queryKind is one part of the traffic mix.
type queryKind string

const (
	pointRead       queryKind = "point_read"
	readBeforeWrite queryKind = "read_before_write"
	monthlyTotals   queryKind = "monthly_totals"
	amountRead      queryKind = "amount_read"
	nameRange       queryKind = "name_range"
	insertEntry     queryKind = "insert"
	updateAccount   queryKind = "update"
)

// mix is the traffic mix, by share of queries.
var mix = []struct {
	kind   queryKind
	weight int
}{
	{pointRead, 30},
	{readBeforeWrite, 15},
	{monthlyTotals, 15},
	{amountRead, 10},
	{nameRange, 10},
	{insertEntry, 10},
	{updateAccount, 10},
}

// pickKind maps a number in [0, 100) to a query kind by the mix's weights.
func pickKind(roll int) queryKind {
	for _, part := range mix {
		if roll < part.weight {
			return part.kind
		}
		roll -= part.weight
	}
	return mix[len(mix)-1].kind
}

// nameBounds are BETWEEN bounds that cross case. Under collation C every
// capitalized name sorts before every lowercase one; under en-US-x-icu case
// is a tie-breaker. Each pair selects some names under one collation and
// none, or others, under the other (planted defect 2).
var nameBounds = [][2]string{
	{"Y", "b"},
	{"a", "B"},
	{"Wa", "c"},
	{"x", "Z"},
}

var currencies = []string{"USD", "EUR", "GBP", "JPY"}

const (
	pointReadSQL       = "SELECT id, customer_id, currency FROM accounts WHERE id = $1"
	recentEntriesSQL   = "SELECT id, amount, booked_at FROM entries WHERE account_id = $1 ORDER BY id LIMIT 20"
	insertEntrySQL     = "INSERT INTO entries (account_id, amount, booked_at) VALUES ($1, $2, now())"
	monthlyTotalsSQL   = "SELECT date_trunc('month', booked_at AT TIME ZONE 'UTC') AS month, sum(amount) AS total FROM entries WHERE account_id = $1 AND booked_at >= $2 AND booked_at < $3 GROUP BY 1"
	amountReadSQL      = "SELECT id, amount FROM entries WHERE id = $1"
	nameRangeSQL       = "SELECT id, name FROM customers WHERE name BETWEEN $1 AND $2"
	updateAccountSQL   = "UPDATE accounts SET currency = $2 WHERE id = $1"
	transactionTimeout = 30 * time.Second
)

type client struct {
	connection *pgx.Conn
	random     *rand.Rand
	ranges     ranges
	tally      *tally
	logger     *slog.Logger
}

func (c *client) run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		kind := pickKind(c.random.IntN(100))
		err := c.send(ctx, kind)
		if ctx.Err() != nil {
			return
		}
		c.tally.record(kind, err)
		if err != nil {
			c.logger.Debug("query failed", "kind", kind, "err", err)
		}
	}
}

// send runs one query of the kind and reads its whole result.
func (c *client) send(ctx context.Context, kind queryKind) error {
	switch kind {
	case pointRead:
		return c.read(ctx, pointReadSQL, c.account())
	case readBeforeWrite:
		return c.readBeforeWrite(ctx)
	case monthlyTotals:
		month := c.random.IntN(len(c.ranges.monthStarts) - 1)
		return c.read(ctx, monthlyTotalsSQL, c.account(), c.ranges.monthStarts[month], c.ranges.monthStarts[month+1])
	case amountRead:
		return c.read(ctx, amountReadSQL, 1+c.random.Int64N(c.ranges.maxEntry))
	case nameRange:
		bounds := nameBounds[c.random.IntN(len(nameBounds))]
		return c.read(ctx, nameRangeSQL, bounds[0], bounds[1])
	case insertEntry:
		_, err := c.connection.Exec(ctx, insertEntrySQL, c.account(), c.amount())
		return err
	case updateAccount:
		_, err := c.connection.Exec(ctx, updateAccountSQL, c.account(), currencies[c.random.IntN(len(currencies))])
		return err
	}
	return fmt.Errorf("unknown query kind %q", kind)
}

func (c *client) read(ctx context.Context, sql string, arguments ...any) error {
	rows, err := c.connection.Query(ctx, sql, arguments...)
	if err != nil {
		return err
	}
	for rows.Next() {
	}
	rows.Close()
	return rows.Err()
}

// readBeforeWrite reads an account's first entries and adds one, in a
// transaction: the read is in the transaction's write-free prefix, so the
// proxy can shadow it.
func (c *client) readBeforeWrite(ctx context.Context) error {
	transactionCtx, cancel := context.WithTimeout(ctx, transactionTimeout)
	defer cancel()
	transaction, err := c.connection.Begin(transactionCtx)
	if err != nil {
		return err
	}
	defer func() { _ = transaction.Rollback(context.WithoutCancel(transactionCtx)) }()
	account := c.account()
	rows, err := transaction.Query(transactionCtx, recentEntriesSQL, account)
	if err != nil {
		return err
	}
	for rows.Next() {
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if _, err := transaction.Exec(transactionCtx, insertEntrySQL, account, c.amount()); err != nil {
		return err
	}
	return transaction.Commit(transactionCtx)
}

func (c *client) account() int64 { return 1 + c.random.Int64N(c.ranges.maxAccount) }

// amount is a value in [-1000, 1000) with 6 decimal places, half of them
// with sub-cent digits, like the seed data.
func (c *client) amount() string {
	micros := c.random.Int64N(2_000_000_000) - 1_000_000_000
	if c.random.IntN(2) == 0 {
		micros -= micros % 10_000
	}
	sign := ""
	if micros < 0 {
		sign, micros = "-", -micros
	}
	return fmt.Sprintf("%s%d.%06d", sign, micros/1_000_000, micros%1_000_000)
}

// tally counts queries and errors by kind.
type tally struct {
	queries map[queryKind]*atomic.Int64
	errors  map[queryKind]*atomic.Int64
}

func newTally() *tally {
	counts := &tally{queries: map[queryKind]*atomic.Int64{}, errors: map[queryKind]*atomic.Int64{}}
	for _, part := range mix {
		counts.queries[part.kind] = &atomic.Int64{}
		counts.errors[part.kind] = &atomic.Int64{}
	}
	return counts
}

func (t *tally) record(kind queryKind, err error) {
	t.queries[kind].Add(1)
	if err != nil {
		t.errors[kind].Add(1)
	}
}

// summary is the JSON line loadgen prints when it stops.
type summary struct {
	Queries map[queryKind]int64 `json:"queries"`
	Errors  map[queryKind]int64 `json:"errors"`
}

func (t *tally) summary() summary {
	result := summary{Queries: map[queryKind]int64{}, Errors: map[queryKind]int64{}}
	for kind, count := range t.queries {
		result.Queries[kind] = count.Load()
		result.Errors[kind] = t.errors[kind].Load()
	}
	return result
}
