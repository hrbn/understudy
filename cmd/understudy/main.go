// Command understudy is a Postgres proxy that relays client traffic to the
// primary, replays safe reads on a shadow database and compares the
// results.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/classify"
	"github.com/hrbn/understudy/internal/compare"
	"github.com/hrbn/understudy/internal/config"
	"github.com/hrbn/understudy/internal/frontend"
	"github.com/hrbn/understudy/internal/lifecycle"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/preflight"
	"github.com/hrbn/understudy/internal/results"
	"github.com/hrbn/understudy/internal/session"
	"github.com/hrbn/understudy/internal/shadow"
	"github.com/hrbn/understudy/internal/sqlconn"
	"github.com/hrbn/understudy/internal/telemetry"
	"github.com/hrbn/understudy/internal/wal"
)

const (
	primaryDialTimeout = 10 * time.Second
	adminShutdownWait  = time.Second
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, logOutput io.Writer) int {
	flags := flag.NewFlagSet("understudy", flag.ContinueOnError)
	flags.SetOutput(logOutput)
	configPath := flags.String("config", "understudy.yaml", "path to the YAML config file")
	logLevel := flags.String("log-level", "info", "debug, info, warn or error")
	if err := flags.Parse(args); err != nil {
		return lifecycle.ExitStartupFailure
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		_, _ = fmt.Fprintf(logOutput, "understudy: -log-level: %v\n", err)
		return lifecycle.ExitStartupFailure
	}
	logger := telemetry.NewLogger(logOutput, level)

	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Error("loading the config", "error", err)
		return lifecycle.ExitStartupFailure
	}
	proxy, err := assemble(cfg, logger)
	if err != nil {
		logger.Error("startup failed", "error", err)
		return lifecycle.ExitStartupFailure
	}

	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(signals)
	return lifecycle.Run(context.Background(), proxy.runOptions(cfg, signals, logger))
}

// proxy is every long-lived part of the process, built from the config.
type proxy struct {
	metrics        *telemetry.Metrics
	results        *results.Store
	registry       *lifecycle.Registry
	listener       *frontend.Listener
	admin          *telemetry.Admin
	stopRecords    context.CancelFunc
	internalErrors chan error
	logger         *slog.Logger

	*shadowPath
}

// shadowPath is everything after the session: catalogs, classifier, WAL
// sampler, admission, gate, workers and preflight.
type shadowPath struct {
	connections    []*sqlconn.Conn
	primaryLoader  *catalog.Loader
	shadowLoader   *catalog.Loader
	allowList      *shadow.AllowList
	classifier     *classify.Classifier
	sampler        *wal.Sampler
	admission      *shadow.Admission
	gate           *shadow.Gate
	pool           *shadow.Pool
	preflight      *preflight.Preflight
	catalogRefresh time.Duration

	background     context.Context
	stopBackground context.CancelFunc
	backgroundDone sync.WaitGroup
}

func assemble(cfg config.Config, logger *slog.Logger) (*proxy, error) {
	serverTLS, err := frontend.ServerTLSConfig(cfg.Primary.CertFile, cfg.Primary.KeyFile)
	if err != nil {
		return nil, err
	}
	upstreamTLS, err := frontend.UpstreamTLSConfig(cfg.Primary.CAFile, cfg.Primary.ServerName)
	if err != nil {
		return nil, err
	}
	dialer := frontend.PrimaryDialer{Address: cfg.Primary.Address, TLS: upstreamTLS, Timeout: primaryDialTimeout}
	cancels := frontend.NewCancelKeys(dialer)
	metrics := telemetry.NewMetrics()
	clock := model.RealClock{}
	store := results.NewStore(results.Config{
		MaxShapes: cfg.Results.MaxShapes, ExamplesPerClass: cfg.Report.ExamplesPerClass,
		MaxExampleBytes: int(cfg.Report.MaxExampleBytes), WarmupEnds: clock.Now().Add(cfg.Run.Warmup.Std()),
	}, clock, metrics)
	registry := lifecycle.NewRegistry()
	maxDecoded := int(cfg.Session.MaxDecodedMessage)

	path, err := assembleShadowPath(cfg, store, clock, logger, metrics)
	if err != nil {
		return nil, err
	}
	recordsContext, stopRecords := context.WithCancel(context.Background())
	server := &session.Server{
		Dialer:                 dialer,
		Cancels:                cancels,
		Records:                path.classifier,
		Outcomes:               store,
		PrimaryTime:            primaryTimeDiscarder{},
		Registry:               registry,
		Metrics:                metrics,
		Logger:                 logger,
		MaxDecoded:             maxDecoded,
		MaxRecordBytes:         int(cfg.Session.MaxRecordBytes),
		CanonicalMaxValueBytes: int(cfg.Compare.CanonicalMaxValueBytes),
		FinalContext:           recordsContext,
	}
	return &proxy{
		metrics:  metrics,
		results:  store,
		registry: registry,
		listener: &frontend.Listener{
			TLS: serverTLS, Handler: server, Cancels: cancels, MaxDecoded: maxDecoded, Logger: logger,
		},
		admin:          telemetry.NewAdmin(metrics),
		stopRecords:    stopRecords,
		internalErrors: make(chan error, 2),
		logger:         logger,
		shadowPath:     path,
	}, nil
}

func assembleShadowPath(cfg config.Config, store *results.Store, clock model.Clock, logger *slog.Logger,
	metrics *telemetry.Metrics,
) (*shadowPath, error) {
	charger := telemetry.UsageCharger{Metrics: metrics}
	primaryCatalog := sqlconn.New(cfg.Roles.CatalogDSN)
	samplerConnection := sqlconn.New(cfg.Roles.CatalogDSN)
	shadowCatalog := sqlconn.New(cfg.Roles.ShadowCatalogDSN)
	progressConnection := sqlconn.New(cfg.Roles.ShadowCatalogDSN)
	path := &shadowPath{
		connections:    []*sqlconn.Conn{primaryCatalog, samplerConnection, shadowCatalog, progressConnection},
		catalogRefresh: cfg.Catalog.Refresh.Std(),
	}

	// Admission is built first: the gate, the shadow catalog and preflight
	// report to it, and it calls back into the gate and preflight.
	path.admission = shadow.NewAdmission(shadow.BreakerConfig{
		Window: cfg.Breaker.Window.Std(), MinAttempts: cfg.Breaker.MinAttempts, FailureRatio: cfg.Breaker.FailureRatio,
		OpenPeriod: cfg.Breaker.OpenPeriod.Std(), MaxOpenPeriod: cfg.Breaker.MaxOpenPeriod.Std(), Trials: cfg.Breaker.Trials,
	}, nil, store, func(ctx context.Context) error { return path.preflight.ShadowReady(ctx) }, clock, logger, metrics)

	path.primaryLoader = catalog.NewLoader(primaryCatalog, catalog.LoaderConfig{
		Scope: catalog.FullScope, Side: "primary", Publication: cfg.Replication.Publication,
		Refresh: cfg.Catalog.Refresh.Std(), QueryTimeout: cfg.Catalog.QueryTimeout.Std(), Settings: cfg.Settings.Allowlist,
	}, clock, charger, nil, logger)
	path.shadowLoader = catalog.NewLoader(shadowCatalog, catalog.LoaderConfig{
		Scope: catalog.TypesScope, Side: "shadow",
		Refresh: cfg.Catalog.Refresh.Std(), QueryTimeout: cfg.Catalog.QueryTimeout.Std(),
	}, clock, nil, path.admission, logger)

	path.classifier = classify.New(classify.Config{
		Workers: cfg.Classify.Workers, WorkerChannel: cfg.Classify.WorkerChannel,
		MaxInflightBytes: int64(cfg.Classify.MaxInflightBytes), CacheEntries: cfg.Classify.CacheEntries,
		Allowlist: cfg.Settings.Allowlist, Ignore: cfg.Settings.Ignore,
		DeniedViews: cfg.Classify.DeniedViews, AllowedFunctions: cfg.Classify.AllowedFunctions,
	}, path.primaryLoader.Snapshot, path.admission, store, clock, logger)

	path.sampler = wal.NewSampler(samplerConnection, clock, charger, wal.SamplerConfig{
		Interval: cfg.WAL.SampleInterval.Std(), IdleInterval: cfg.WAL.IdleSampleInterval.Std(), History: samplerHistory,
	})
	progress := &lazySubscriptionProgress{
		querier: progressConnection, subscription: cfg.Replication.Subscription, snapshots: path.shadowLoader.Snapshot,
	}
	path.gate = shadow.NewGate(shadow.GateConfig{
		MaxBytes: int64(cfg.Gate.MaxBytes), MaxAge: cfg.Gate.MaxAge.Std(),
		PollInterval: cfg.Gate.ProgressPollInterval.Std(), PollTimeout: cfg.Gate.PollTimeout.Std(),
	}, path.sampler, progress, path.sampler, path.admission, store, nil, clock, logger, metrics)
	path.gate.SetTrialTracker(path.admission)
	path.admission.SetGate(path.gate)
	path.sampler.OnIdleSample(path.gate.IdleSampled)

	types := shadow.NewTypeMapper(path.primaryLoader.Snapshot, path.shadowLoader.Snapshot)
	var allowed compare.AllowFunc
	if entries := cfg.Compare.AllowColumnShape; len(entries) > 0 {
		var allowances []shadow.ColumnAllowance
		for _, entry := range entries {
			allowances = append(allowances, shadow.ColumnAllowance{Column: entry.Column, From: entry.From, To: entry.To})
		}
		allowList, err := shadow.NewAllowList(allowances, path.primaryLoader, path.shadowLoader, logger)
		if err != nil {
			return nil, err
		}
		path.allowList, allowed = allowList, allowList.Allowed
	}
	dispatcher := shadow.NewDispatcher(store, unverifiedCandidates{outcomes: store}, path.admission, types, allowed, logger, metrics)
	limits := shadow.ResultLimits{
		CanonicalMaxValueBytes: int(cfg.Compare.CanonicalMaxValueBytes), ExampleBytes: int(cfg.Compare.ExampleBytes),
	}
	path.pool = shadow.NewPool(shadow.WorkerConfig{
		Workers: cfg.Shadow.Workers, StatementTimeout: cfg.Shadow.StatementTimeout.Std(), LockTimeout: cfg.Shadow.LockTimeout.Std(),
	}, shadow.PgDialer(cfg.Roles.ShadowDSN, limits, clock), path.gate, dispatcher, path.admission, types, clock, logger)

	path.preflight = preflight.New(preflight.Config{
		Publication: cfg.Replication.Publication, Subscription: cfg.Replication.Subscription,
		RecheckDSN: cfg.Roles.RecheckDSN, ShadowDSN: cfg.Roles.ShadowDSN,
		SubscriptionPoll: cfg.Preflight.SubscriptionPoll.Std(), QueryTimeout: cfg.Catalog.QueryTimeout.Std(),
	}, primaryCatalog, shadowCatalog, nil, path.admission, store, clock, logger, metrics)
	return path, nil
}

// samplerHistory is how many WAL samples the sampler keeps for lag in
// seconds: 10 minutes at the default 100 ms interval.
const samplerHistory = 6000

// startShadowPath loads both catalogs once and starts every background loop.
// A catalog that fails to load is retried at the next refresh; until the
// primary's loads, statements are skipped with catalog_not_loaded.
func (p *shadowPath) startShadowPath(ctx context.Context, logger *slog.Logger) {
	p.background, p.stopBackground = context.WithCancel(context.WithoutCancel(ctx))
	for _, loader := range []*catalog.Loader{p.primaryLoader, p.shadowLoader} {
		if err := loader.Load(ctx); err != nil {
			logger.Warn("first catalog load failed; retrying at the next refresh", "error", err)
		}
	}
	p.classifier.Start()
	p.pool.Start(p.background) //nolint:contextcheck // the pool outlives startup; drain stops it through Stop
	loops := []func(context.Context){
		p.primaryLoader.Run, p.shadowLoader.Run, p.sampler.Run, p.gate.Run, p.admission.Run, p.preflight.Watch,
	}
	if p.allowList != nil {
		loops = append(loops, func(ctx context.Context) { p.refreshAllowList(ctx, logger) })
	}
	for _, loop := range loops {
		p.backgroundDone.Go(func() { loop(p.background) })
	}
}

// refreshAllowList resolves the column-shape allow list after each primary
// catalog refresh.
func (p *shadowPath) refreshAllowList(ctx context.Context, logger *slog.Logger) {
	for {
		if err := p.allowList.Refresh(ctx); err != nil && ctx.Err() == nil {
			logger.Warn("resolving compare.allow_column_shape", "error", err)
		}
		timer := time.NewTimer(p.catalogRefresh)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// stopBackgroundLoops ends the loops and closes the proxy's connections.
func (p *shadowPath) stopBackgroundLoops(ctx context.Context) error {
	if p.stopBackground != nil {
		p.stopBackground()
		p.backgroundDone.Wait()
	}
	for _, connection := range p.connections {
		_ = connection.Close(ctx)
	}
	return nil
}

// start opens both listeners and serves them in the background. A serving
// failure after start goes to internalErrors.
func (p *proxy) start(ctx context.Context, cfg config.Config) error {
	p.startShadowPath(ctx, p.logger)
	var listenConfig net.ListenConfig
	clientListener, err := listenConfig.Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	adminListener, err := listenConfig.Listen(ctx, "tcp", cfg.AdminListen)
	if err != nil {
		_ = clientListener.Close()
		return fmt.Errorf("admin_listen: %w", err)
	}
	// The listeners outlive start's context: drain stops them with Close
	// and Shutdown.
	go func() { //nolint:contextcheck // see above
		if err := p.listener.Serve(clientListener); err != nil {
			p.internalErrors <- fmt.Errorf("client listener: %w", err)
		}
	}()
	go func() {
		if err := p.admin.Serve(adminListener); err != nil {
			p.internalErrors <- fmt.Errorf("admin listener: %w", err)
		}
	}()
	return nil
}

func (p *proxy) runOptions(cfg config.Config, signals <-chan os.Signal, logger *slog.Logger) lifecycle.Options {
	return lifecycle.Options{
		Preflight:      p.preflight.Run,
		Start:          func(ctx context.Context) error { return p.start(ctx, cfg) },
		InternalErrors: p.internalErrors,
		DrainStarted:   p.admission.Drain,
		Listener:       p.listener,
		Registry:       p.registry,
		Readiness:      p.admin,
		// Drain step 4, in order: sessions' final records, the classifier's
		// queued records, the gate's jobs, the workers' current jobs, then
		// the background loops.
		Components: []lifecycle.Component{
			{Name: "session records", Stop: func(context.Context) error {
				p.stopRecords()
				return nil
			}},
			{Name: "classifier", Stop: p.classifier.Stop},
			{Name: "gate", Stop: func(context.Context) error {
				p.gate.DrainAll(outcome.Drain)
				return nil
			}},
			{Name: "shadow workers", Stop: p.pool.Stop},
			{Name: "background loops", Stop: p.stopBackgroundLoops},
			// The admin server stops last, so metrics stay readable for
			// the whole drain.
			{Name: "admin", Stop: func(ctx context.Context) error {
				shutdownContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), adminShutdownWait)
				defer cancel()
				if err := p.admin.Shutdown(shutdownContext); err != nil && !errors.Is(err, context.DeadlineExceeded) {
					return err
				}
				return nil
			}},
		},
		Progress: p.results,
		Limits: lifecycle.Limits{
			Duration:      cfg.Run.Duration.Std(),
			MaxStatements: cfg.Run.MaxStatements,
			MaxShadowed:   cfg.Run.MaxShadowed,
		},
		DrainDeadline: cfg.Drain.Deadline.Std(),
		Signals:       signals,
		Logger:        logger,
	}
}
