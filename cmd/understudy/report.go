package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/config"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/recheck"
	"github.com/hrbn/understudy/internal/report"
	"github.com/hrbn/understudy/internal/results"
	"github.com/hrbn/understudy/internal/telemetry"
)

// typeLookupWait bounds the format_type lookups of one report, which run
// on the catalog connection after the drain deadline may have passed.
const typeLookupWait = 2 * time.Second

// runReport builds and writes this run's reports.
type runReport struct {
	store         *results.Store
	budget        *recheck.TimeBudget
	overhead      *telemetry.Overhead
	primaryLoader *catalog.Loader
	shadowLoader  *catalog.Loader
	writer        report.Writer
	settings      map[string]string
	verdict       results.VerdictConfig
	showValues    bool
	canonicalMax  int
	interval      time.Duration
	startedAt     time.Time
	clock         model.Clock
	logger        *slog.Logger
}

func newRunReport(cfg config.Config, store *results.Store, budget *recheck.TimeBudget, overhead *telemetry.Overhead,
	primaryLoader, shadowLoader *catalog.Loader, clock model.Clock, logger *slog.Logger,
) (*runReport, error) {
	if err := os.MkdirAll(cfg.Report.Dir, 0o750); err != nil {
		return nil, fmt.Errorf("report.dir: %w", err)
	}
	runID, err := report.NewRunIDNow()
	if err != nil {
		return nil, err
	}
	settings, err := cfg.ReportSettings()
	if err != nil {
		return nil, err
	}
	logger.Info("run started", "run_id", runID, "report_dir", cfg.Report.Dir)
	return &runReport{
		store: store, budget: budget, overhead: overhead, primaryLoader: primaryLoader, shadowLoader: shadowLoader,
		writer:   report.Writer{Dir: cfg.Report.Dir, RunID: runID, TopN: cfg.Report.TopN},
		settings: settings,
		verdict: results.VerdictConfig{
			MinSamplesPerShape:    cfg.Verdict.MinSamplesPerShape,
			MinCoverage:           cfg.Verdict.MinCoverage,
			MaxUnverifiedFraction: cfg.Verdict.MaxUnverifiedFraction,
		},
		showValues: cfg.Report.ShowValues, canonicalMax: int(cfg.Compare.CanonicalMaxValueBytes),
		interval: cfg.Report.InterimInterval.Std(), startedAt: clock.Now(), clock: clock, logger: logger,
	}, nil
}

func (r *runReport) build(ctx context.Context, isInterim bool) report.Report {
	summary := r.store.Summary()
	client, rechecks := r.budget.Totals()
	overhead := map[string]report.OverheadCount{}
	for kind, total := range r.overhead.Totals() {
		overhead[kind] = report.OverheadCount{Queries: total.Queries, Time: total.Time}
	}
	typesContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), typeLookupWait)
	defer cancel()
	return report.Build(typesContext, report.Input{
		RunID: r.writer.RunID, PrimaryVersion: serverVersion(r.primaryLoader), ShadowVersion: serverVersion(r.shadowLoader),
		StartedAt: r.startedAt, EndedAt: r.clock.Now(), Settings: r.settings,
		IsInterim: isInterim, ShowValues: r.showValues, CanonicalMaxValueBytes: r.canonicalMax,
		Summary: summary, Verdict: results.Compute(summary, r.verdict), Types: r.primaryLoader,
		ClientPrimaryTime: client, RecheckPrimaryTime: rechecks, Overhead: overhead,
	})
}

// writeInterim writes the interim report every report.interim_interval
// until ctx ends.
func (r *runReport) writeInterim(ctx context.Context) {
	if r.interval <= 0 {
		return
	}
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.writer.WriteInterim(r.build(ctx, true)); err != nil {
				r.logger.Warn("writing the interim report", "error", err)
			}
		}
	}
}

// writeFinal writes the final reports. The drain runs it after every
// statement is counted, so the report's accounting identity holds. It
// doesn't depend on ctx's deadline: the report is written even when the
// drain used all of it.
func (r *runReport) writeFinal(ctx context.Context) error {
	built := r.build(ctx, false)
	if err := r.writer.WriteFinal(built); err != nil {
		return err
	}
	jsonPath, markdownPath := r.writer.FinalPaths()
	r.logger.Info("report written", "verdict", built.Verdict.Result, "reasons", built.Verdict.Reasons,
		"json", jsonPath, "markdown", markdownPath)
	return nil
}

// serverVersion formats the server_version_num of the loader's last
// snapshot as major.minor, or "unknown" before the first load.
func serverVersion(loader *catalog.Loader) string {
	snapshot := loader.Snapshot()
	if snapshot == nil || snapshot.ServerVersionNum == 0 {
		return "unknown"
	}
	number := snapshot.ServerVersionNum
	return strconv.Itoa(number/10000) + "." + strconv.Itoa(number%10000)
}

// renderMarkdownFile reads a JSON report and writes its Markdown beside it,
// FILE.json to FILE.md, using the run's report.top_n. It renders a report
// again after the Markdown template changes.
func renderMarkdownFile(jsonPath string, logOutput io.Writer) int {
	fail := func(err error) int {
		_, _ = fmt.Fprintf(logOutput, "understudy: -markdown: %v\n", err)
		return 1
	}
	if !strings.HasSuffix(jsonPath, ".json") {
		return fail(fmt.Errorf("%s: want a .json file", jsonPath))
	}
	data, err := os.ReadFile(jsonPath) //nolint:gosec // G304: the operator names the report to render.
	if err != nil {
		return fail(err)
	}
	var source report.Report
	if err := json.Unmarshal(data, &source); err != nil {
		return fail(fmt.Errorf("%s: %w", jsonPath, err))
	}
	topN, _ := strconv.Atoi(source.Run.Settings["report.top_n"])
	markdown, err := report.RenderMarkdown(source, topN)
	if err != nil {
		return fail(err)
	}
	if err := os.WriteFile(strings.TrimSuffix(jsonPath, ".json")+".md", markdown, 0o600); err != nil {
		return fail(err)
	}
	return 0
}
