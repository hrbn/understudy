//go:build integration || conformance

package pgtest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.yaml.in/yaml/v3"

	"github.com/hrbn/understudy/internal/report"
)

var (
	buildOnce   sync.Once
	binaryPath  string
	errBuildBin error
)

// ProxyBinary builds cmd/understudy once per test run.
func ProxyBinary(t testing.TB) string {
	t.Helper()
	buildOnce.Do(func() {
		directory, err := os.MkdirTemp("", "understudy-it-")
		if err != nil {
			errBuildBin = err
			return
		}
		binaryPath = filepath.Join(directory, "understudy")
		build := exec.CommandContext(context.Background(), "go", "build", "-o", binaryPath, "./cmd/understudy")
		build.Dir = RepoRoot()
		if output, err := build.CombinedOutput(); err != nil {
			errBuildBin = fmt.Errorf("go build: %v\n%s", err, output)
		}
	})
	if errBuildBin != nil {
		t.Fatal(errBuildBin)
	}
	return binaryPath
}

// Proxy is a running proxy binary.
type Proxy struct {
	Port     int
	AdminURL string
	// ReportDir is the run's report.dir, in the test's temporary directory
	// unless overrides set report.
	ReportDir string

	cluster  *Cluster
	command  *exec.Cmd
	output   *lockedBuffer
	exited   chan struct{}
	exitCode int
}

type lockedBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(data)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

// FreePort returns a localhost TCP port that was free a moment ago.
func FreePort(t testing.TB) int {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	return listener.Addr().(*net.TCPAddr).Port
}

// StartProxy writes a config for the cluster, starts the binary and waits
// until /readyz answers 200. overrides are merged over the top-level keys.
func StartProxy(t testing.TB, cluster *Cluster, overrides map[string]any) *Proxy {
	t.Helper()
	directory := t.TempDir()
	certFile := filepath.Join(directory, "primary.pem")
	keyFile := filepath.Join(directory, "primary.key")
	if err := os.WriteFile(certFile, cluster.ServerCert, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, cluster.ServerKey, 0o600); err != nil {
		t.Fatal(err)
	}
	host, port := cluster.endpoint(t, cluster.Primary)
	proxyPort, adminPort := FreePort(t), FreePort(t)
	settings := map[string]any{
		"listen":       fmt.Sprintf("127.0.0.1:%d", proxyPort),
		"admin_listen": fmt.Sprintf("127.0.0.1:%d", adminPort),
		"primary": map[string]any{
			"address": fmt.Sprintf("%s:%d", host, port), "server_name": "localhost",
			"ca_file": cluster.CAFile, "cert_file": certFile, "key_file": keyFile,
		},
		"roles": map[string]any{
			"recheck_dsn":        cluster.PrimaryDSN(t, RoleRecheck),
			"catalog_dsn":        cluster.PrimaryDSN(t, RoleCatalog),
			"shadow_dsn":         shadowDSN(t, cluster, RoleShadow),
			"shadow_catalog_dsn": shadowDSN(t, cluster, RoleCatalog),
		},
		"replication": map[string]any{"publication": Publication, "subscription": Subscription},
		"report":      map[string]any{"dir": filepath.Join(directory, "reports")},
	}
	for key, value := range overrides {
		settings[key] = value
	}
	configData, err := yaml.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	configFile := filepath.Join(directory, "understudy.yaml")
	if err := os.WriteFile(configFile, configData, 0o600); err != nil {
		t.Fatal(err)
	}

	reportDir := filepath.Join(directory, "reports")
	if report, isMap := settings["report"].(map[string]any); isMap {
		if dir, isString := report["dir"].(string); isString {
			reportDir = dir
		}
	}
	proxy := &Proxy{
		Port:      proxyPort,
		AdminURL:  fmt.Sprintf("http://127.0.0.1:%d", adminPort),
		ReportDir: reportDir,
		cluster:   cluster,
		output:    &lockedBuffer{},
		exited:    make(chan struct{}),
	}
	proxy.command = exec.CommandContext(context.Background(), ProxyBinary(t), "-config", configFile)
	proxy.command.Stdout = proxy.output
	proxy.command.Stderr = proxy.output
	if err := proxy.command.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		_ = proxy.command.Wait()
		proxy.exitCode = proxy.command.ProcessState.ExitCode()
		close(proxy.exited)
	}()
	t.Cleanup(func() {
		select {
		case <-proxy.exited:
		default:
			_ = proxy.command.Process.Kill()
			<-proxy.exited
		}
		if t.Failed() {
			t.Logf("proxy output:\n%s", proxy.output.String())
		}
	})
	proxy.waitReady(t)
	return proxy
}

func (p *Proxy) waitReady(t testing.TB) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); {
		select {
		case <-p.exited:
			t.Fatalf("proxy exited with %d before it was ready:\n%s", p.exitCode, p.output.String())
		default:
		}
		request, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, p.AdminURL+"/readyz", nil)
		if response, err := client.Do(request); err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("proxy not ready after 15 s:\n%s", p.output.String())
}

// DSN returns a superuser connection string through the proxy. extra is
// appended, for example "channel_binding=require". It names 127.0.0.1, the
// address the proxy listens on. With localhost, libpq first tries ::1 and
// then opens a new socket for 127.0.0.1, and psycopg's tests that poll the
// connection themselves keep waiting on the refused socket.
func (p *Proxy) DSN(extra string) string {
	return p.cluster.PrimaryDSNVia("", "127.0.0.1", p.Port, extra)
}

// Output returns what the proxy has logged so far.
func (p *Proxy) Output() string { return p.output.String() }

// FinalReport reads the run's final JSON report, which the proxy writes
// during the drain.
func (p *Proxy) FinalReport(t testing.TB) report.Report {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(p.ReportDir, "report-*.json"))
	if err != nil {
		t.Fatal(err)
	}
	var finals []string
	for _, path := range paths {
		if !strings.HasSuffix(path, ".interim.json") {
			finals = append(finals, path)
		}
	}
	if len(finals) != 1 {
		t.Fatalf("report.dir holds final reports %v, want one", finals)
	}
	data, err := os.ReadFile(finals[0])
	if err != nil {
		t.Fatal(err)
	}
	var decoded report.Report
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("%s: %v", finals[0], err)
	}
	if _, err := os.Stat(strings.TrimSuffix(finals[0], ".json") + ".md"); err != nil {
		t.Errorf("no Markdown report next to %s: %v", finals[0], err)
	}
	return decoded
}

// ResidentBytes reads the proxy's resident set size with ps, which reports
// KiB on Linux and macOS.
func (p *Proxy) ResidentBytes(t testing.TB) int64 {
	t.Helper()
	output, err := exec.CommandContext(t.Context(), "ps", "-o", "rss=", "-p", strconv.Itoa(p.command.Process.Pid)).Output()
	if err != nil {
		t.Fatalf("ps: %v", err)
	}
	kibibytes, err := strconv.ParseInt(strings.TrimSpace(string(output)), 10, 64)
	if err != nil {
		t.Fatalf("ps output %q: %v", output, err)
	}
	return kibibytes << 10
}

// WatchMemory samples resident memory until stop is called, which returns
// the peak.
func (p *Proxy) WatchMemory(t testing.TB) (stop func() int64) {
	t.Helper()
	var peak atomic.Int64
	peak.Store(p.ResidentBytes(t))
	done := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				output, err := exec.CommandContext(t.Context(), "ps", "-o", "rss=", "-p", strconv.Itoa(p.command.Process.Pid)).Output()
				if err != nil {
					continue
				}
				if kibibytes, err := strconv.ParseInt(strings.TrimSpace(string(output)), 10, 64); err == nil && kibibytes<<10 > peak.Load() {
					peak.Store(kibibytes << 10)
				}
			}
		}
	}()
	return func() int64 {
		close(done)
		<-finished
		return peak.Load()
	}
}

// Signal sends a signal to the proxy process.
func (p *Proxy) Signal(t testing.TB, signal os.Signal) {
	t.Helper()
	if err := p.command.Process.Signal(signal); err != nil {
		t.Fatal(err)
	}
}

// WaitExit waits for the proxy to exit and returns its exit code.
func (p *Proxy) WaitExit(t testing.TB, timeout time.Duration) int {
	t.Helper()
	select {
	case <-p.exited:
		return p.exitCode
	case <-time.After(timeout):
		t.Fatalf("proxy still running after %v:\n%s", timeout, p.output.String())
		return -1
	}
}

// shadowDSN is the DSN the proxy under test uses to reach the shadow as
// the role: through Toxiproxy when the cluster has one, and a primary DSN
// when the cluster has no shadow (the shadow checks then fail and hold the
// breaker open).
func shadowDSN(t testing.TB, cluster *Cluster, role string) string {
	t.Helper()
	switch {
	case cluster.Shadow == nil:
		return cluster.PrimaryDSN(t, role)
	case cluster.shadowRoute != nil:
		user, password := cluster.credentials(role)
		return fmt.Sprintf("host=%s port=%s dbname=%s user=%s password=%s sslmode=disable",
			cluster.shadowRoute.host, cluster.shadowRoute.port, Database, user, password)
	}
	return cluster.ShadowDSN(t, role)
}

// ContainerFile is a file to place in a host-network container.
type ContainerFile struct {
	Path string
	Data []byte
}

// RunOnHostNetwork runs a command in a container from the primary's image on
// the host network, so it reaches the proxy on localhost, and returns its
// output and exit code. It's how tests run psql and pgbench, which the host
// may not have.
func (c *Cluster) RunOnHostNetwork(t testing.TB, timeout time.Duration, files []ContainerFile, command ...string) (string, int) {
	t.Helper()
	return RunImageOnHostNetwork(t, "postgres:"+c.PrimaryVersion, timeout, files, command...)
}

// RunImageOnHostNetwork is RunOnHostNetwork with another image, for client
// libraries the Postgres image doesn't have.
func RunImageOnHostNetwork(t testing.TB, image string, timeout time.Duration, files []ContainerFile, command ...string) (string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	containerFiles := make([]testcontainers.ContainerFile, 0, len(files))
	for _, file := range files {
		containerFiles = append(containerFiles, testcontainers.ContainerFile{
			Reader: bytes.NewReader(file.Data), ContainerFilePath: file.Path, FileMode: 0o644,
		})
	}
	runner, err := testcontainers.Run(ctx, image,
		testcontainers.WithFiles(containerFiles...),
		testcontainers.WithHostConfigModifier(func(hostConfig *container.HostConfig) { hostConfig.NetworkMode = "host" }),
		testcontainers.WithCmd(command...),
		testcontainers.WithWaitStrategyAndDeadline(timeout, wait.ForExit().WithExitTimeout(timeout)),
	)
	testcontainers.CleanupContainer(t, runner)
	if err != nil {
		t.Fatalf("host-network container: %v", err)
	}
	state, err := runner.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	logs, err := runner.Logs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = logs.Close() }()
	output, _ := io.ReadAll(logs)
	return string(output), state.ExitCode
}

// ContainerDSN rewrites a DSN from PrimaryDSNVia for use inside a
// RunOnHostNetwork container, where the CA is at caPath.
func (c *Cluster) ContainerDSN(dsn, caPath string) string {
	return strings.Replace(dsn, "sslrootcert="+c.CAFile, "sslrootcert="+caPath, 1)
}

// CAData returns the CA certificate's PEM bytes.
func (c *Cluster) CAData(t testing.TB) []byte {
	t.Helper()
	data, err := os.ReadFile(c.CAFile)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
