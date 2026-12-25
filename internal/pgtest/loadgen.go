//go:build integration

package pgtest

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

var (
	loadgenOnce  sync.Once
	loadgenPath  string
	errBuildLoad error
)

// LoadgenBinary builds cmd/loadgen once per test run.
func LoadgenBinary(t testing.TB) string {
	t.Helper()
	loadgenOnce.Do(func() {
		directory, err := os.MkdirTemp("", "understudy-loadgen-")
		if err != nil {
			errBuildLoad = err
			return
		}
		loadgenPath = filepath.Join(directory, "loadgen")
		build := exec.CommandContext(context.Background(), "go", "build", "-o", loadgenPath, "./cmd/loadgen")
		build.Dir = RepoRoot()
		if output, err := build.CombinedOutput(); err != nil {
			errBuildLoad = fmt.Errorf("go build: %v\n%s", err, output)
		}
	})
	if errBuildLoad != nil {
		t.Fatal(errBuildLoad)
	}
	return loadgenPath
}

// LoadgenSummary is the JSON line cmd/loadgen prints when it stops.
type LoadgenSummary struct {
	Queries map[string]int64 `json:"queries"`
	Errors  map[string]int64 `json:"errors"`
}

// TotalQueries is the number of queries sent, across kinds.
func (s LoadgenSummary) TotalQueries() int64 {
	var total int64
	for _, count := range s.Queries {
		total += count
	}
	return total
}

// TotalErrors is the number of failed queries, across kinds.
func (s LoadgenSummary) TotalErrors() int64 {
	var total int64
	for _, count := range s.Errors {
		total += count
	}
	return total
}

// Loadgen is a running cmd/loadgen.
type Loadgen struct {
	command *exec.Cmd
	output  strings.Builder
	logs    strings.Builder
	exited  chan error
}

// StartLoadgen starts cmd/loadgen against dsn. It runs until Stop, or for
// duration if that is positive.
func StartLoadgen(t testing.TB, dsn string, rate float64, clients int, duration time.Duration) *Loadgen {
	t.Helper()
	loadgen := &Loadgen{exited: make(chan error, 1)}
	loadgen.command = exec.CommandContext(context.Background(), LoadgenBinary(t), //nolint:gosec // G204: the binary built above.
		"-dsn", dsn, "-rate", strconv.FormatFloat(rate, 'f', -1, 64),
		"-clients", strconv.Itoa(clients), "-duration", duration.String())
	loadgen.command.Stdout = &loadgen.output
	loadgen.command.Stderr = &loadgen.logs
	if err := loadgen.command.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { loadgen.exited <- loadgen.command.Wait() }()
	t.Cleanup(func() { _ = loadgen.command.Process.Kill() })
	return loadgen
}

// Wait waits for loadgen to stop by itself and returns its summary.
func (l *Loadgen) Wait(t testing.TB, timeout time.Duration) LoadgenSummary {
	t.Helper()
	select {
	case err := <-l.exited:
		return l.summary(t, err)
	case <-time.After(timeout):
		t.Fatalf("loadgen didn't stop within %s", timeout)
		return LoadgenSummary{}
	}
}

// Stop sends loadgen SIGTERM and returns its summary.
func (l *Loadgen) Stop(t testing.TB) LoadgenSummary {
	t.Helper()
	if err := l.command.Process.Signal(os.Interrupt); err != nil {
		t.Fatalf("signal loadgen: %v", err)
	}
	return l.Wait(t, 30*time.Second)
}

func (l *Loadgen) summary(t testing.TB, err error) LoadgenSummary {
	t.Helper()
	if err != nil {
		t.Fatalf("loadgen: %v\n%s", err, l.logs.String())
	}
	var summary LoadgenSummary
	if err := json.Unmarshal([]byte(l.output.String()), &summary); err != nil {
		t.Fatalf("loadgen summary %q: %v", l.output.String(), err)
	}
	return summary
}

// RunLoadgen runs cmd/loadgen against dsn for duration and returns its
// summary. It fails the test if loadgen exits with an error.
func RunLoadgen(t testing.TB, dsn string, rate float64, clients int, duration time.Duration) LoadgenSummary {
	t.Helper()
	return StartLoadgen(t, dsn, rate, clients, duration).Wait(t, duration+time.Minute)
}
