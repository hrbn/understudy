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
	"net/http"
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
	"github.com/hrbn/understudy/internal/jobconn"
	"github.com/hrbn/understudy/internal/lifecycle"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/preflight"
	"github.com/hrbn/understudy/internal/recheck"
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
	healthcheckURL := flags.String("healthcheck", "", "GET this URL, exit 0 on HTTP 200 and 1 otherwise, then stop (for container healthchecks)")
	markdownSource := flags.String("markdown", "", "render this JSON report's Markdown next to it (FILE.json to FILE.md), then stop")
	if err := flags.Parse(args); err != nil {
		return lifecycle.ExitStartupFailure
	}
	if *healthcheckURL != "" {
		return checkHealth(*healthcheckURL, logOutput)
	}
	if *markdownSource != "" {
		return renderMarkdownFile(*markdownSource, logOutput)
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
	report         *runReport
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
	budget         *recheck.TimeBudget
	scheduler      *recheck.Scheduler
	recheckPool    *recheck.Pool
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

	budget := recheck.NewTimeBudget(recheck.BudgetConfig{
		Fraction: cfg.Recheck.BudgetFraction, Window: cfg.Recheck.BudgetWindow.Std(),
		TimeoutFactor: cfg.Recheck.TimeoutFactor, MinTimeout: cfg.Recheck.MinTimeout.Std(),
		MaxTimeout: cfg.Shadow.StatementTimeout.Std(),
	}, clock, recheck.BudgetMetrics{
		Earned: metrics.BudgetSeconds.WithLabelValues("available"), Used: metrics.BudgetSeconds.WithLabelValues("used"),
	})
	overhead := telemetry.NewOverhead(metrics)
	path, err := assembleShadowPath(cfg, store, budget, overhead, clock, logger, metrics)
	if err != nil {
		return nil, err
	}
	reporter, err := newRunReport(cfg, store, budget, overhead, path.primaryLoader, path.shadowLoader, clock, logger)
	if err != nil {
		return nil, err
	}
	recordsContext, stopRecords := context.WithCancel(context.Background())
	server := &session.Server{
		Dialer:                 dialer,
		Cancels:                cancels,
		Records:                path.classifier,
		Outcomes:               store,
		PrimaryTime:            budget,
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
		report:   reporter,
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

func assembleShadowPath(cfg config.Config, store *results.Store, budget *recheck.TimeBudget, overhead *telemetry.Overhead,
	clock model.Clock, logger *slog.Logger, metrics *telemetry.Metrics,
) (*shadowPath, error) {
	primaryCatalog := sqlconn.New(cfg.Roles.CatalogDSN)
	samplerConnection := sqlconn.New(cfg.Roles.CatalogDSN)
	shadowCatalog := sqlconn.New(cfg.Roles.ShadowCatalogDSN)
	progressConnection := sqlconn.New(cfg.Roles.ShadowCatalogDSN)
	path := &shadowPath{
		connections:    []*sqlconn.Conn{primaryCatalog, samplerConnection, shadowCatalog, progressConnection},
		catalogRefresh: cfg.Catalog.Refresh.Std(),
		budget:         budget,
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
	}, clock, overhead, nil, logger)
	path.shadowLoader = catalog.NewLoader(shadowCatalog, catalog.LoaderConfig{
		Scope: catalog.TypesScope, Side: "shadow",
		Refresh: cfg.Catalog.Refresh.Std(), QueryTimeout: cfg.Catalog.QueryTimeout.Std(),
	}, clock, nil, path.admission, logger)

	path.classifier = classify.New(classify.Config{
		Workers: cfg.Classify.Workers, WorkerChannel: cfg.Classify.WorkerChannel,
		MaxInflightBytes: int64(cfg.Classify.MaxInflightBytes), MaxHeldBytes: int64(cfg.Classify.MaxHeldBytes),
		CacheEntries: cfg.Classify.CacheEntries,
		Allowlist:    cfg.Settings.Allowlist, Ignore: cfg.Settings.Ignore,
		DeniedViews: cfg.Classify.DeniedViews, AllowedFunctions: cfg.Classify.AllowedFunctions,
	}, path.primaryLoader.Snapshot, path.admission, store, clock, logger)

	path.sampler = wal.NewSampler(samplerConnection, clock, overhead, wal.SamplerConfig{
		Interval: cfg.WAL.SampleInterval.Std(), IdleInterval: cfg.WAL.IdleSampleInterval.Std(), History: samplerHistory,
	})
	progress := &lazySubscriptionProgress{
		querier: progressConnection, subscription: cfg.Replication.Subscription, snapshots: path.shadowLoader.Snapshot,
	}
	// The subscription source runs on the shadow, so its polls aren't
	// primary overhead and the gate gets no charger.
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
	limits := jobconn.ResultLimits{
		CanonicalMaxValueBytes: int(cfg.Compare.CanonicalMaxValueBytes), ExampleBytes: int(cfg.Compare.ExampleBytes),
	}
	path.recheckPool = recheck.NewPool(jobconn.PgDialer(cfg.Roles.RecheckDSN, limits, clock), clock,
		cfg.Recheck.Pool, cfg.Recheck.LockTimeout.Std(), logger)
	round := &recheck.Round{
		Primary: path.recheckPool, Shadow: shadow.NewRecheckSubmitter(path.admission, clock), Stamper: path.sampler,
		Budget: budget, Clock: clock, MaxRounds: cfg.Recheck.MaxRounds, Allowed: allowed,
		ConfirmDelay: cfg.Recheck.ConfirmDelay.Std(), SecondConfirmDelay: cfg.Recheck.SecondConfirmDelay.Std(),
	}
	path.scheduler = recheck.NewScheduler(round, budget, store, clock, recheck.SchedulerConfig{
		Concurrency: cfg.Recheck.Pool, MaxWait: cfg.Recheck.CandidateMaxWait.Std(),
		MaxCandidateBytes: int(cfg.Recheck.MaxCandidateBytes), ChurnLimit: cfg.Recheck.ChurnLimit,
		WarmupEnds: store.WarmupEnds(), MaxShapeRecords: cfg.Results.MaxShapes,
	}, logger, metrics.Rechecks)
	dispatcher := shadow.NewDispatcher(store, path.scheduler, path.admission, types, allowed, logger, metrics)
	path.pool = shadow.NewPool(shadow.WorkerConfig{
		Workers: cfg.Shadow.Workers, StatementTimeout: cfg.Shadow.StatementTimeout.Std(), LockTimeout: cfg.Shadow.LockTimeout.Std(),
	}, jobconn.PgDialer(cfg.Roles.ShadowDSN, limits, clock), path.gate, dispatcher, path.admission, types, clock, logger)

	path.preflight = preflight.New(preflight.Config{
		Publication: cfg.Replication.Publication, Subscription: cfg.Replication.Subscription,
		RecheckDSN: cfg.Roles.RecheckDSN, ShadowDSN: cfg.Roles.ShadowDSN,
		SubscriptionPoll: cfg.Preflight.SubscriptionPoll.Std(), QueryTimeout: cfg.Catalog.QueryTimeout.Std(),
	}, primaryCatalog, shadowCatalog, nil, path.admission, store, clock, logger, metrics)
	return path, nil
}

// samplerHistory is how many WAL samples the sampler keeps for lag in
// seconds: 60 seconds when jobs keep it sampling at the default 10 ms
// interval, longer when they arrive more slowly.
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
	p.pool.Start(p.background)      //nolint:contextcheck // the pool outlives startup; drain stops it through Stop
	p.scheduler.Start(p.background) //nolint:contextcheck // the same, through the recheck component
	loops := []func(context.Context){
		p.primaryLoader.Run, p.shadowLoader.Run, p.sampler.Run, p.gate.Run, p.admission.Run, p.preflight.Watch,
		p.budget.Run,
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
	p.backgroundDone.Go(func() { p.report.writeInterim(p.background) }) //nolint:contextcheck // stopped with the background loops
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
		// queued records, the gate's jobs, the workers' current jobs and the
		// rechecks. Every statement is counted by then, so step 5 writes the
		// report, before the background loops close the catalog connection
		// that format_type uses.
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
			// Rechecks stop after the workers, so candidates from the
			// workers' last jobs are counted (as unverified (budget) if they
			// can't run); a recheck waiting for S′ gets the drain as its
			// reply.
			{Name: "recheck", Stop: func(ctx context.Context) error {
				if err := p.scheduler.Stop(ctx); err != nil {
					return err
				}
				p.recheckPool.Close()
				return nil
			}},
			{Name: "report", Stop: p.report.writeFinal},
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

const healthcheckTimeout = 2 * time.Second

// checkHealth is the -healthcheck mode: the proxy image has no shell or
// curl, so its container healthcheck runs the binary against /readyz.
func checkHealth(url string, logOutput io.Writer) int {
	ctx, cancel := context.WithTimeout(context.Background(), healthcheckTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		_, _ = fmt.Fprintf(logOutput, "understudy: -healthcheck: %v\n", err)
		return 1
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		_, _ = fmt.Fprintf(logOutput, "understudy: -healthcheck: %v\n", err)
		return 1
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		_, _ = fmt.Fprintf(logOutput, "understudy: -healthcheck: %s\n", response.Status)
		return 1
	}
	return 0
}
