//go:build integration || conformance

// Package pgtest starts a primary and a shadow joined by logical replication,
// for integration tests. Both run in Docker on one network with the aliases
// primary and shadow, so the subscription's connection string survives a
// shadow restart.
package pgtest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/hrbn/understudy/internal/testutil"
)

const (
	// Database is the database both servers serve.
	Database = "app"
	// Publication is the publication on the primary.
	Publication = "understudy_pub"
	// Subscription is the subscription on the shadow, and its slot's name.
	Subscription = "understudy_sub"

	// Superuser is the role clients connect as through the proxy.
	Superuser     = "postgres"
	postgresPort  = "5432/tcp"
	certDirectory = "/understudy"
)

// Roles, as deploy/sql/roles-*.sql create them.
const (
	RoleRecheck = "understudy_recheck"
	RoleCatalog = "understudy_catalog"
	RoleShadow  = "understudy_shadow"
	RoleRepl    = "understudy_repl"
)

// Options configures a cluster. Zero values take the defaults noted.
type Options struct {
	// PrimaryVersion and ShadowVersion are Postgres major versions. They
	// default to PG_PRIMARY_VERSION and PG_SHADOW_VERSION, then 18 and 19.
	PrimaryVersion string
	ShadowVersion  string
	// PrimarySchema and ShadowSchema are SQL files, relative to the
	// repository root, applied with psql before replication starts. The
	// shadow file defaults to the primary file.
	PrimarySchema string
	ShadowSchema  string
	// PrimarySeed is a SQL file run on the primary after the schemas and
	// before replication starts, so the initial table sync copies its rows.
	// SeedVariables are passed to psql as -v name=value.
	PrimarySeed   string
	SeedVariables map[string]string
	// PrimaryHostnames are added to the primary certificate's names, next to
	// localhost, 127.0.0.1 and primary.
	PrimaryHostnames []string
	// PrimarySettings are extra postgres -c settings for the primary.
	PrimarySettings []string
	// IsPrimaryOnly starts no shadow and no replication, for tests of the
	// relay alone (milestone 1 conformance).
	IsPrimaryOnly bool
	// HasShadowToxiproxy puts a Toxiproxy container in front of the shadow.
	// The proxy under test then reaches the shadow through it, which
	// SlowShadow needs.
	HasShadowToxiproxy bool
}

// Cluster is a running primary and shadow. Its methods fail the test on error.
type Cluster struct {
	Primary *testcontainers.DockerContainer
	Shadow  *testcontainers.DockerContainer

	PrimaryVersion string
	ShadowVersion  string

	// CAFile is a host path to the CA that signed the primary's certificate.
	CAFile string
	// Certificates for tests that terminate TLS as the primary (milestone 1).
	ServerCert []byte
	ServerKey  []byte

	superuserPassword string
	passwordByRole    map[string]string
	docker            *testcontainers.DockerClient
	shadowRoute       *shadowRoute
}

// RepoRoot is the repository's root directory.
func RepoRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..")
}

func versionFromEnv(value, name, fallback string) string {
	if value != "" {
		return value
	}
	if fromEnv := os.Getenv(name); fromEnv != "" {
		return fromEnv
	}
	return fallback
}

func randomPassword(t testing.TB) string {
	t.Helper()
	buffer := make([]byte, 16)
	if _, err := rand.Read(buffer); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(buffer)
}

// tlsInitScript runs once, as the postgres user, while the image initializes
// the data directory. It installs the certificate and turns TLS on for the
// final server start. The image's temporary init server gets the command-line
// settings too, so ssl=on can't be passed there before the files exist.
const tlsInitScript = `#!/bin/sh
set -e
cp ` + certDirectory + `/server.crt ` + certDirectory + `/server.key ` + certDirectory + `/ca.crt "$PGDATA/"
chmod 600 "$PGDATA/server.key"
cat >> "$PGDATA/postgresql.conf" <<EOF
ssl = on
ssl_cert_file = 'server.crt'
ssl_key_file = 'server.key'
ssl_ca_file = 'ca.crt'
password_encryption = 'scram-sha-256'
EOF
cat > "$PGDATA/pg_hba.conf" <<EOF
local all all trust
hostssl all all all scram-sha-256
EOF
`

// Start runs a primary and a shadow, loads the schema, creates the
// publication, roles and subscription, and waits until every table is
// synchronized. Containers are removed when the test ends.
func Start(t testing.TB, options Options) *Cluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	cluster := &Cluster{
		PrimaryVersion:    versionFromEnv(options.PrimaryVersion, "PG_PRIMARY_VERSION", "18"),
		ShadowVersion:     versionFromEnv(options.ShadowVersion, "PG_SHADOW_VERSION", "19"),
		superuserPassword: randomPassword(t),
		passwordByRole: map[string]string{
			RoleRecheck: randomPassword(t),
			RoleCatalog: randomPassword(t),
			RoleShadow:  randomPassword(t),
			RoleRepl:    randomPassword(t),
		},
	}

	certs, err := testutil.GenerateCertificates(append([]string{"localhost", "127.0.0.1", "primary"}, options.PrimaryHostnames...))
	if err != nil {
		t.Fatal(err)
	}
	cluster.ServerCert, cluster.ServerKey = certs.ServerCert, certs.ServerKey
	cluster.CAFile = filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(cluster.CAFile, certs.CA, 0o600); err != nil {
		t.Fatal(err)
	}

	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatalf("docker client: %v", err)
	}
	cluster.docker = docker
	t.Cleanup(func() { _ = docker.Close() })

	clusterNetwork, err := network.New(ctx)
	if err != nil {
		t.Fatalf("docker network: %v", err)
	}
	t.Cleanup(func() { _ = clusterNetwork.Remove(context.Background()) })

	primaryArgs := []string{
		"postgres",
		"-c", "wal_level=logical",
		"-c", "shared_preload_libraries=pg_stat_statements",
		"-c", "max_wal_senders=20",
		"-c", "max_replication_slots=20",
	}
	for _, setting := range options.PrimarySettings {
		primaryArgs = append(primaryArgs, "-c", setting)
	}
	cluster.Primary = cluster.runServer(t, ctx, "primary", cluster.PrimaryVersion, clusterNetwork, primaryArgs,
		testcontainers.WithFiles(
			testcontainers.ContainerFile{Reader: bytes.NewReader(certs.ServerCert), ContainerFilePath: certDirectory + "/server.crt", FileMode: 0o644},
			// Readable by the postgres user so the init script can copy it;
			// the copy in the data directory is 0600. A throwaway test key.
			testcontainers.ContainerFile{Reader: bytes.NewReader(certs.ServerKey), ContainerFilePath: certDirectory + "/server.key", FileMode: 0o644},
			testcontainers.ContainerFile{Reader: bytes.NewReader(certs.CA), ContainerFilePath: certDirectory + "/ca.crt", FileMode: 0o644},
			testcontainers.ContainerFile{Reader: strings.NewReader(tlsInitScript), ContainerFilePath: "/docker-entrypoint-initdb.d/00-tls.sh", FileMode: 0o755},
		))
	if options.IsPrimaryOnly {
		if options.PrimarySchema != "" {
			cluster.RunPSQLFile(t, ctx, cluster.Primary, options.PrimarySchema)
		}
		// An empty publication and the primary roles, so the proxy's
		// preflight passes. With no shadow, the shadow checks fail and hold
		// the breaker open, so nothing is shadowed.
		cluster.setUpPrimary(t, ctx, "CREATE PUBLICATION "+Publication)
		return cluster
	}
	cluster.Shadow = cluster.runServer(t, ctx, "shadow", cluster.ShadowVersion, clusterNetwork,
		[]string{"postgres", "-c", "max_logical_replication_workers=8"},
		testcontainers.WithFiles(
			testcontainers.ContainerFile{Reader: bytes.NewReader(certs.CA), ContainerFilePath: certDirectory + "/ca.crt", FileMode: 0o644},
		))

	if options.HasShadowToxiproxy {
		cluster.startShadowRoute(t, ctx, clusterNetwork)
	}

	primarySchema := options.PrimarySchema
	shadowSchema := options.ShadowSchema
	if shadowSchema == "" {
		shadowSchema = primarySchema
	}
	if primarySchema != "" {
		cluster.LoadSchema(t, primarySchema, shadowSchema)
	}
	if options.PrimarySeed != "" {
		var variables []string
		for name, value := range options.SeedVariables {
			variables = append(variables, "-v", name+"="+value)
		}
		cluster.RunPSQLFile(t, ctx, cluster.Primary, options.PrimarySeed, variables...)
	}
	cluster.startReplication(t, ctx)
	return cluster
}

func (c *Cluster) runServer(t testing.TB, ctx context.Context, alias, version string, clusterNetwork *testcontainers.DockerNetwork, args []string, extra ...testcontainers.ContainerCustomizer) *testcontainers.DockerContainer {
	t.Helper()
	customizers := []testcontainers.ContainerCustomizer{
		network.WithNetwork([]string{alias}, clusterNetwork),
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_PASSWORD": c.superuserPassword,
			"POSTGRES_DB":       Database,
		}),
		testcontainers.WithExposedPorts(postgresPort),
		testcontainers.WithCmd(args...),
		testcontainers.WithWaitStrategyAndDeadline(2*time.Minute,
			// The image starts a temporary server to initialize, then the
			// final one.
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
			wait.ForListeningPort(postgresPort),
		),
	}
	container, err := testcontainers.Run(ctx, "postgres:"+version, append(customizers, extra...)...)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatalf("start %s (postgres:%s): %v", alias, version, err)
	}
	return container
}

// LoadSchema applies a schema file to each server with psql. Paths are
// relative to the repository root.
func (c *Cluster) LoadSchema(t testing.TB, primaryFile, shadowFile string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	c.RunPSQLFile(t, ctx, c.Primary, primaryFile)
	c.RunPSQLFile(t, ctx, c.Shadow, shadowFile)
}

// RunPSQLFile copies a file from the repository into the container and runs
// it with psql as the superuser, stopping at the first error. Extra
// arguments, such as -v name=value, are passed to psql; env sets variables
// for \getenv.
func (c *Cluster) RunPSQLFile(t testing.TB, ctx context.Context, container *testcontainers.DockerContainer, file string, extra ...string) {
	t.Helper()
	c.runPSQLFile(t, ctx, container, file, nil, extra...)
}

func (c *Cluster) runPSQLFile(t testing.TB, ctx context.Context, container *testcontainers.DockerContainer, file string, env []string, extra ...string) {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(RepoRoot(), file)) //nolint:gosec // G304: test files from the repository.
	if err != nil {
		t.Fatal(err)
	}
	target := "/tmp/" + filepath.Base(file)
	if err := container.CopyToContainer(ctx, content, target, 0o644); err != nil {
		t.Fatalf("copy %s: %v", file, err)
	}
	command := append([]string{"psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-U", Superuser, "-d", Database, "-f", target}, extra...)
	exitCode, output, err := container.Exec(ctx, command, tcexec.Multiplexed(), tcexec.WithUser("postgres"), tcexec.WithEnv(env))
	if err != nil {
		t.Fatalf("psql %s: %v", file, err)
	}
	text, _ := io.ReadAll(output)
	if exitCode != 0 {
		t.Fatalf("psql %s exited %d:\n%s", file, exitCode, text)
	}
}

// setUpPrimary creates pg_stat_statements, the publication and the
// primary's roles.
func (c *Cluster) setUpPrimary(t testing.TB, ctx context.Context, createPublication string) {
	t.Helper()
	c.ExecPrimary(t, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
	c.ExecPrimary(t, createPublication)
	c.runPSQLFile(t, ctx, c.Primary, "deploy/sql/roles-primary.sql", []string{
		"UNDERSTUDY_RECHECK_PASSWORD=" + c.passwordByRole[RoleRecheck],
		"UNDERSTUDY_CATALOG_PASSWORD=" + c.passwordByRole[RoleCatalog],
		"UNDERSTUDY_REPL_PASSWORD=" + c.passwordByRole[RoleRepl],
	}, "-v", "pub="+Publication)
}

func (c *Cluster) startReplication(t testing.TB, ctx context.Context) {
	t.Helper()
	c.setUpPrimary(t, ctx, fmt.Sprintf("CREATE PUBLICATION %s FOR ALL TABLES", Publication))

	connection := fmt.Sprintf("host=primary port=5432 dbname=%s user=%s password=%s sslmode=verify-full sslrootcert=%s/ca.crt",
		Database, RoleRepl, c.passwordByRole[RoleRepl], certDirectory)
	c.ExecShadow(t, fmt.Sprintf("CREATE SUBSCRIPTION %s CONNECTION '%s' PUBLICATION %s", Subscription, connection, Publication))
	c.runPSQLFile(t, ctx, c.Shadow, "deploy/sql/roles-shadow.sql", []string{
		"UNDERSTUDY_SHADOW_PASSWORD=" + c.passwordByRole[RoleShadow],
		"UNDERSTUDY_CATALOG_PASSWORD=" + c.passwordByRole[RoleCatalog],
	}, "-v", "sub="+Subscription)
	c.WaitForSync(t, 2*time.Minute)
}

// WaitForSync waits until every subscribed table is in the r (ready) state.
func (c *Cluster) WaitForSync(t testing.TB, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		pending := c.QueryShadowValue(t, "SELECT count(*) FROM pg_subscription_rel WHERE srsubstate <> 'r'")
		if pending == "0" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s tables still synchronizing after %v", pending, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// Password returns a role's password.
func (c *Cluster) Password(role string) string { return c.passwordByRole[role] }

func (c *Cluster) endpoint(t testing.TB, container *testcontainers.DockerContainer) (string, uint16) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := container.MappedPort(ctx, postgresPort)
	if err != nil {
		t.Fatal(err)
	}
	return host, port.Num()
}

// PrimaryDSN returns a connection string to the primary for the role, over
// TLS with the certificate verified. An empty role means the superuser.
func (c *Cluster) PrimaryDSN(t testing.TB, role string) string {
	t.Helper()
	host, port := c.endpoint(t, c.Primary)
	user, password := c.credentials(role)
	return fmt.Sprintf("host=%s port=%d dbname=%s user=%s password=%s sslmode=verify-full sslrootcert=%s",
		host, port, Database, user, password, c.CAFile)
}

// PrimaryDSNVia returns a connection string for the role that reaches the
// primary through host and port, such as a proxy, with the same database,
// password and certificate verification as PrimaryDSN. extra is appended,
// for example "channel_binding=require".
func (c *Cluster) PrimaryDSNVia(role, host string, port int, extra string) string {
	user, password := c.credentials(role)
	return strings.TrimSpace(fmt.Sprintf("host=%s port=%d dbname=%s user=%s password=%s sslmode=verify-full sslrootcert=%s %s",
		host, port, Database, user, password, c.CAFile, extra))
}

// ShadowDSN returns a connection string to the shadow for the role. The port
// is read again on each call, because a restarted container can get a new one.
func (c *Cluster) ShadowDSN(t testing.TB, role string) string {
	t.Helper()
	host, port := c.endpoint(t, c.Shadow)
	user, password := c.credentials(role)
	return fmt.Sprintf("host=%s port=%d dbname=%s user=%s password=%s sslmode=disable", host, port, Database, user, password)
}

func (c *Cluster) credentials(role string) (string, string) {
	if role == "" {
		return Superuser, c.superuserPassword
	}
	return role, c.passwordByRole[role]
}

// Connect opens a pgconn connection and closes it when the test ends.
func Connect(t testing.TB, dsn string) *pgconn.PgConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	connection, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close(context.Background()) })
	return connection
}

func (c *Cluster) execAs(t testing.TB, dsn, sql string) []*pgconn.Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	connection, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = connection.Close(context.Background()) }()
	results, err := connection.Exec(ctx, sql).ReadAll()
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return results
}

// ExecPrimary runs SQL on the primary as the superuser.
func (c *Cluster) ExecPrimary(t testing.TB, sql string) {
	t.Helper()
	c.execAs(t, c.PrimaryDSN(t, ""), sql)
}

// ExecShadow runs SQL on the shadow as the superuser.
func (c *Cluster) ExecShadow(t testing.TB, sql string) {
	t.Helper()
	c.execAs(t, c.ShadowDSN(t, ""), sql)
}

// QueryShadowValue runs a one-value query on the shadow as the superuser.
func (c *Cluster) QueryShadowValue(t testing.TB, sql string) string {
	t.Helper()
	return firstValue(t, sql, c.execAs(t, c.ShadowDSN(t, ""), sql))
}

// QueryPrimaryValue runs a one-value query on the primary as the superuser.
func (c *Cluster) QueryPrimaryValue(t testing.TB, sql string) string {
	t.Helper()
	return firstValue(t, sql, c.execAs(t, c.PrimaryDSN(t, ""), sql))
}

func firstValue(t testing.TB, sql string, results []*pgconn.Result) string {
	t.Helper()
	if len(results) == 0 || len(results[0].Rows) == 0 || len(results[0].Rows[0]) == 0 {
		t.Fatalf("%s returned no value", sql)
	}
	return string(results[0].Rows[0][0])
}

// PauseReplication disables the subscription, so the shadow stops applying
// changes. The apply worker's pg_stat_subscription row disappears.
func (c *Cluster) PauseReplication(t testing.TB) {
	t.Helper()
	c.ExecShadow(t, fmt.Sprintf("ALTER SUBSCRIPTION %s DISABLE", Subscription))
}

// ResumeReplication enables the subscription again.
func (c *Cluster) ResumeReplication(t testing.TB) {
	t.Helper()
	c.ExecShadow(t, fmt.Sprintf("ALTER SUBSCRIPTION %s ENABLE", Subscription))
}

// KillShadow stops the shadow container at once.
func (c *Cluster) KillShadow(t testing.TB) {
	t.Helper()
	immediately := time.Duration(0)
	if err := c.Shadow.Stop(t.Context(), &immediately); err != nil {
		t.Fatalf("kill shadow: %v", err)
	}
}

// StartShadow starts the shadow container again after KillShadow.
func (c *Cluster) StartShadow(t testing.TB) {
	t.Helper()
	if err := c.Shadow.Start(t.Context()); err != nil {
		t.Fatalf("start shadow: %v", err)
	}
}

// PauseShadow freezes the shadow container's processes (docker pause), so
// connections hang without being refused.
func (c *Cluster) PauseShadow(t testing.TB) {
	t.Helper()
	if _, err := c.docker.ContainerPause(t.Context(), c.Shadow.GetContainerID(), client.ContainerPauseOptions{}); err != nil {
		t.Fatalf("pause shadow: %v", err)
	}
}

// UnpauseShadow resumes the shadow container after PauseShadow.
func (c *Cluster) UnpauseShadow(t testing.TB) {
	t.Helper()
	if _, err := c.docker.ContainerUnpause(t.Context(), c.Shadow.GetContainerID(), client.ContainerUnpauseOptions{}); err != nil {
		t.Fatalf("unpause shadow: %v", err)
	}
}
