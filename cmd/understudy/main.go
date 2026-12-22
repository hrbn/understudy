// Command understudy is a Postgres proxy that relays client traffic to the
// primary and, from milestone 2, replays safe reads on a shadow database
// and compares the results.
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
	"syscall"
	"time"

	"github.com/hrbn/understudy/internal/config"
	"github.com/hrbn/understudy/internal/frontend"
	"github.com/hrbn/understudy/internal/lifecycle"
	"github.com/hrbn/understudy/internal/session"
	"github.com/hrbn/understudy/internal/telemetry"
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
	outcomes       *outcomeCounter
	registry       *lifecycle.Registry
	listener       *frontend.Listener
	admin          *telemetry.Admin
	stopRecords    context.CancelFunc
	internalErrors chan error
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
	outcomes := &outcomeCounter{metrics: metrics}
	registry := lifecycle.NewRegistry()
	recordsContext, stopRecords := context.WithCancel(context.Background())
	maxDecoded := int(cfg.Session.MaxDecodedMessage)

	server := &session.Server{
		Dialer:                 dialer,
		Cancels:                cancels,
		Records:                statementDiscarder{outcomes: outcomes},
		Outcomes:               outcomes,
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
		outcomes: outcomes,
		registry: registry,
		listener: &frontend.Listener{
			TLS: serverTLS, Handler: server, Cancels: cancels, MaxDecoded: maxDecoded, Logger: logger,
		},
		admin:          telemetry.NewAdmin(metrics),
		stopRecords:    stopRecords,
		internalErrors: make(chan error, 2),
	}, nil
}

// start opens both listeners and serves them in the background. A serving
// failure after start goes to internalErrors.
func (p *proxy) start(ctx context.Context, cfg config.Config) error {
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
		Start:          func(ctx context.Context) error { return p.start(ctx, cfg) },
		InternalErrors: p.internalErrors,
		Listener:       p.listener,
		Registry:       p.registry,
		Readiness:      p.admin,
		Components: []lifecycle.Component{
			{Name: "session records", Stop: func(context.Context) error {
				p.stopRecords()
				return nil
			}},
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
		Progress: p.outcomes,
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
