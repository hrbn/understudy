//go:build conformance

// Package conformance runs client suites through the proxy: pgx's own tests,
// a psql session and pgbench (design item 78). Run it with make conformance.
package conformance

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/pgtest"
)

func TestConformance(t *testing.T) {
	cluster := pgtest.Start(t, pgtest.Options{
		PrimaryVersion: "18",
		IsPrimaryOnly:  true,
		PrimarySchema:  "test/conformance/pgx-setup.sql",
	})
	proxy := pgtest.StartProxy(t, cluster, nil)

	t.Run("pgx", func(t *testing.T) { testPgx(t, cluster, proxy) })
	t.Run("psycopg", func(t *testing.T) { testPsycopg(t, cluster, proxy) })
	t.Run("psql", func(t *testing.T) { testPSQLSession(t, cluster, proxy) })
	t.Run("pgbench", func(t *testing.T) { testPgbench(t, cluster, proxy) })
}

// testEvent is one line of go test -json output.
type testEvent struct {
	Action  string
	Package string
	Test    string
	Output  string
}

// pgxRun is the outcome of one run of pgx's test packages.
type pgxRun struct {
	failed          []string
	outputByTest    map[string]string
	passed, skipped int
}

// runPgxSuite runs run-pgx.sh against dsn.
func runPgxSuite(t *testing.T, dsn string) pgxRun {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Minute)
	defer cancel()
	script := filepath.Join(pgtest.RepoRoot(), "test", "conformance", "run-pgx.sh")
	command := exec.CommandContext(ctx, "bash", script)
	command.Env = append(os.Environ(), "PGX_TEST_DATABASE="+dsn)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	stdout, err := command.Output()
	if err != nil && len(stdout) == 0 {
		t.Fatalf("run-pgx.sh: %v\n%s", err, stderr.String())
	}

	run := pgxRun{outputByTest: map[string]string{}}
	builders := map[string]*strings.Builder{}
	scanner := bufio.NewScanner(bytes.NewReader(stdout))
	scanner.Buffer(make([]byte, 0, 1<<20), 16<<20)
	for scanner.Scan() {
		var event testEvent
		if json.Unmarshal(scanner.Bytes(), &event) != nil {
			continue
		}
		name := testName(event)
		switch event.Action {
		case "output":
			if builders[name] == nil {
				builders[name] = &strings.Builder{}
			}
			builders[name].WriteString(event.Output)
		case "fail":
			run.failed = append(run.failed, name)
		case "pass":
			if event.Test != "" {
				run.passed++
			}
		case "skip":
			if event.Test != "" {
				run.skipped++
			}
		}
	}
	for name, builder := range builders {
		run.outputByTest[name] = builder.String()
	}
	return run
}

// testPgx runs pgx's tests directly against the primary and then through
// the proxy. A failure counts against the proxy only when it fails through
// the proxy, passes directly, and isn't in expected-failures-pgx.txt.
// Failures in both runs come from the environment, such as pgx's bundled
// test certificates, which expired in 2023.
func testPgx(t *testing.T, cluster *pgtest.Cluster, proxy *pgtest.Proxy) {
	direct := runPgxSuite(t, cluster.PrimaryDSN(t, ""))
	proxied := runPgxSuite(t, proxy.DSN(""))
	expected := expectedFailures(t, "expected-failures-pgx.txt")

	var unexpected, expectedSeen, environment []string
	for _, name := range proxied.failed {
		switch {
		case slices.Contains(direct.failed, name):
			environment = append(environment, name)
		case expected[name] || expected[parentTest(name)]:
			expectedSeen = append(expectedSeen, name)
		case isExplainedPackageFailure(name, proxied.failed, direct.failed):
		default:
			unexpected = append(unexpected, name)
		}
	}
	t.Logf("pgx directly: %d passed, %d skipped, %d failed", direct.passed, direct.skipped, len(direct.failed))
	t.Logf("pgx through the proxy: %d passed, %d skipped, %d failed (%d also fail directly, %d expected)",
		proxied.passed, proxied.skipped, len(proxied.failed), len(environment), len(expectedSeen))
	for _, name := range environment {
		if !strings.Contains(name, "/") && strings.Contains(name, " ") {
			t.Logf("fails directly too: %s", name)
		}
	}
	for _, name := range unexpected {
		t.Errorf("unexpected failure: %s\n%s", name, proxied.outputByTest[name])
	}
	for name := range expected {
		if !slices.Contains(proxied.failed, name) {
			t.Logf("expected failure now passes; remove it from the list: %s", name)
		}
	}
}

// isExplainedPackageFailure reports whether name is a package whose failure
// is explained by a failing test in it: a package fails when any test does.
func isExplainedPackageFailure(name string, failed ...[]string) bool {
	if strings.Contains(name, " ") {
		return false
	}
	for _, names := range failed {
		if slices.ContainsFunc(names, func(other string) bool { return strings.HasPrefix(other, name+" ") }) {
			return true
		}
	}
	return false
}

func testName(event testEvent) string {
	if event.Test == "" {
		return event.Package
	}
	return event.Package + " " + event.Test
}

// parentTest maps "pkg TestA/sub" to "pkg TestA".
func parentTest(name string) string {
	if index := strings.Index(name, "/"); index >= 0 {
		return name[:index]
	}
	return name
}

// expectedFailures reads one test per line, "package TestName  # reason"
// for pgx and "tests/file.py::test_name  # reason" for psycopg.
func expectedFailures(t *testing.T, file string) map[string]bool {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	expected := map[string]bool{}
	for line := range strings.Lines(string(data)) {
		if index := strings.Index(line, "#"); index >= 0 {
			line = line[:index]
		}
		if fields := strings.Fields(line); len(fields) > 0 {
			expected[strings.Join(fields, " ")] = true
		}
	}
	return expected
}

var backendPID = regexp.MustCompile(`PID \d+`)

// testPSQLSession runs psql-session.sql directly against the primary and
// through the proxy, and requires the same output from both.
func testPSQLSession(t *testing.T, cluster *pgtest.Cluster, proxy *pgtest.Proxy) {
	directory := filepath.Join(pgtest.RepoRoot(), "test", "conformance")
	files := []pgtest.ContainerFile{{Path: "/ca.crt", Data: cluster.CAData(t)}}
	for _, name := range []string{"psql-session.sql", "items.csv"} {
		data, err := os.ReadFile(filepath.Join(directory, name))
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, pgtest.ContainerFile{Path: "/conformance/" + name, Data: data})
	}
	run := func(dsn string) string {
		// stdout and stderr are captured to files and printed in turn,
		// because the container log interleaves the two streams in no
		// fixed order.
		files := append(files, pgtest.ContainerFile{Path: "/conformance/dsn", Data: []byte(cluster.ContainerDSN(dsn, "/ca.crt"))})
		output, exitCode := cluster.RunOnHostNetwork(t, 2*time.Minute, files, "sh", "-c",
			`psql "$(cat /conformance/dsn)" -X -f /conformance/psql-session.sql >/tmp/stdout 2>/tmp/stderr; status=$?; `+
				`cat /tmp/stdout; echo '-- stderr --'; cat /tmp/stderr; exit $status`)
		if exitCode != 0 {
			t.Fatalf("psql exited %d:\n%s", exitCode, output)
		}
		return strings.TrimSpace(backendPID.ReplaceAllString(output, "PID N"))
	}
	direct := run(cluster.PrimaryDSN(t, ""))
	proxied := run(proxy.DSN(""))
	if direct != proxied {
		t.Fatalf("psql output differs through the proxy.\ndirect:\n%s\nthrough the proxy:\n%s", direct, proxied)
	}
	if !strings.Contains(proxied, "done") {
		t.Fatalf("the session didn't reach its end:\n%s", proxied)
	}
	t.Logf("psql session output (identical direct and through the proxy):\n%s", proxied)
}

// testPgbench runs pgbench.sh through the proxy.
func testPgbench(t *testing.T, cluster *pgtest.Cluster, proxy *pgtest.Proxy) {
	script, err := os.ReadFile(filepath.Join(pgtest.RepoRoot(), "test", "conformance", "pgbench.sh"))
	if err != nil {
		t.Fatal(err)
	}
	files := []pgtest.ContainerFile{
		{Path: "/ca.crt", Data: cluster.CAData(t)},
		{Path: "/conformance/pgbench.sh", Data: script},
	}
	output, exitCode := cluster.RunOnHostNetwork(t, 5*time.Minute, files,
		"bash", "/conformance/pgbench.sh", cluster.ContainerDSN(proxy.DSN(""), "/ca.crt"))
	if exitCode != 0 {
		t.Fatalf("pgbench.sh exited %d:\n%s", exitCode, output)
	}
	t.Logf("%s", output)
}

// pythonImage runs run-psycopg.sh; psycopg 3.3 needs Python 3.10 or later.
const pythonImage = "python:3.13-slim"

// pytestSummary matches pytest's last line, such as "3 failed, 2950 passed,
// 120 skipped, 4 xfailed in 301.20s".
var pytestSummary = regexp.MustCompile(`(?m)^=*\s*((?:\d+ \w+(?:, )?)+) in [\d.]+s`)

// psycopgRun is the outcome of one run of psycopg's tests.
type psycopgRun struct {
	failed  []string
	summary string
	output  string
}

// runPsycopgSuite runs run-psycopg.sh in a python container on the host
// network against dsn.
func runPsycopgSuite(t *testing.T, cluster *pgtest.Cluster, dsn string) psycopgRun {
	t.Helper()
	script, err := os.ReadFile(filepath.Join(pgtest.RepoRoot(), "test", "conformance", "run-psycopg.sh"))
	if err != nil {
		t.Fatal(err)
	}
	files := []pgtest.ContainerFile{
		{Path: "/ca.crt", Data: cluster.CAData(t)},
		{Path: "/conformance/run-psycopg.sh", Data: script},
	}
	output, exitCode := pgtest.RunImageOnHostNetwork(t, pythonImage, 30*time.Minute, files,
		"bash", "/conformance/run-psycopg.sh", cluster.ContainerDSN(dsn, "/ca.crt"))
	if exitCode != 0 {
		t.Fatalf("run-psycopg.sh exited %d:\n%s", exitCode, output)
	}
	match := pytestSummary.FindStringSubmatch(output)
	if match == nil {
		t.Fatalf("no pytest summary in the output:\n%s", output)
	}
	run := psycopgRun{summary: match[1], output: output}
	for line := range strings.Lines(output) {
		for _, prefix := range []string{"FAILED ", "ERROR "} {
			if name, isResult := strings.CutPrefix(line, prefix); isResult {
				name, _, _ = strings.Cut(strings.TrimSpace(name), " - ")
				run.failed = append(run.failed, name)
			}
		}
	}
	return run
}

// testPsycopg runs psycopg's tests directly against the primary and then
// through the proxy. As for pgx, a failure counts against the proxy only
// when it fails through the proxy, passes directly, and isn't in
// expected-failures-psycopg.txt.
func testPsycopg(t *testing.T, cluster *pgtest.Cluster, proxy *pgtest.Proxy) {
	direct := runPsycopgSuite(t, cluster, cluster.PrimaryDSN(t, ""))
	proxied := runPsycopgSuite(t, cluster, proxy.DSN(""))
	expected := expectedFailures(t, "expected-failures-psycopg.txt")
	t.Logf("psycopg directly: %s", direct.summary)
	t.Logf("psycopg through the proxy: %s", proxied.summary)
	for _, name := range proxied.failed {
		switch {
		case slices.Contains(direct.failed, name):
			t.Logf("fails directly too: %s", name)
		case expected[name]:
		default:
			t.Errorf("unexpected failure: %s", name)
		}
	}
	for name := range expected {
		if !slices.Contains(proxied.failed, name) {
			t.Logf("expected failure now passes; remove it from the list: %s", name)
		}
	}
	if t.Failed() {
		t.Logf("pytest output through the proxy:\n%s", proxied.output)
	}
}
