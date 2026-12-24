//go:build integration

package integration

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/pgtest"
	"github.com/hrbn/understudy/internal/report"
)

// End-to-end tests through the proxy binary (design item 77, milestone 1
// cases). The proxy runs as a child process on the host and reaches the
// primary through its mapped port. pgx clients run in the test process;
// psql runs in a container on the host network.
//
// Settings:
//
//	UNDERSTUDY_IT_SLOW_BYTES   bytes the slow client reads (default 1 GiB)
//	UNDERSTUDY_IT_LARGE_BYTES  size of each large value (default 256 MiB)
//	UNDERSTUDY_IT_DRAIN_AFTER  load time before SIGTERM in the drain test (default 30s)

func TestProxyMilestone1(t *testing.T) {
	cluster := pgtest.Start(t, pgtest.Options{PrimarySchema: "test/integration/testdata/proxy.sql"})
	t.Logf("primary %s, shadow %s", cluster.PrimaryVersion, cluster.ShadowVersion)

	t.Run("authentication", func(t *testing.T) { testAuthentication(t, cluster) })
	t.Run("cancel", func(t *testing.T) { testCancel(t, cluster) })
	t.Run("slow_client_memory", func(t *testing.T) { testSlowClientMemory(t, cluster) })
	t.Run("large_values_memory", func(t *testing.T) { testLargeValuesMemory(t, cluster) })
	t.Run("drain_under_load", func(t *testing.T) { testDrainUnderLoad(t, cluster) })
}

func envBytes(t *testing.T, name string, fallback int64) int64 {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return parsed
}

const mebibyte = 1 << 20

// testAuthentication checks SCRAM through the proxy with and without
// channel binding, with pgx and psql. channel_binding=require fails unless
// the exchange used SCRAM-SHA-256-PLUS end to end.
func testAuthentication(t *testing.T, cluster *pgtest.Cluster) {
	proxy := pgtest.StartProxy(t, cluster, nil)
	for _, binding := range []string{"require", "disable"} {
		t.Run("pgx_channel_binding_"+binding, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			conn, err := pgx.Connect(ctx, proxy.DSN("channel_binding="+binding))
			if err != nil {
				t.Fatalf("connect: %v", err)
			}
			defer func() { _ = conn.Close(context.Background()) }()
			var user string
			if err := conn.QueryRow(ctx, "SELECT current_user").Scan(&user); err != nil {
				t.Fatal(err)
			}
			if user != "postgres" {
				t.Errorf("current_user %q, want postgres", user)
			}
		})
		t.Run("psql_channel_binding_"+binding, func(t *testing.T) {
			output, exitCode := runPSQL(t, cluster, proxy, "channel_binding="+binding, "SELECT 'through-the-proxy'")
			if exitCode != 0 || !strings.Contains(output, "through-the-proxy") {
				t.Fatalf("psql exited %d:\n%s", exitCode, output)
			}
		})
	}
}

// runPSQL runs psql through the proxy in a host-network container.
func runPSQL(t *testing.T, cluster *pgtest.Cluster, proxy *pgtest.Proxy, extra, sql string) (string, int) {
	t.Helper()
	dsn := cluster.ContainerDSN(proxy.DSN(extra), "/ca.crt")
	return cluster.RunOnHostNetwork(t, 2*time.Minute, []pgtest.ContainerFile{{Path: "/ca.crt", Data: cluster.CAData(t)}},
		"psql", dsn, "-X", "-v", "ON_ERROR_STOP=1", "-c", sql)
}

// testCancel cancels a pg_sleep(10) through the proxy and expects 57014
// within 1 s.
func testCancel(t *testing.T, cluster *pgtest.Cluster) {
	proxy := pgtest.StartProxy(t, cluster, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	conn, err := pgconn.Connect(ctx, proxy.DSN(""))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()

	finished := make(chan error, 1)
	go func() {
		_, err := conn.Exec(ctx, "SELECT pg_sleep(10)").ReadAll()
		finished <- err
	}()
	time.Sleep(500 * time.Millisecond)
	cancelledAt := time.Now()
	if err := conn.CancelRequest(ctx); err != nil {
		t.Fatalf("cancel request: %v", err)
	}
	select {
	case err := <-finished:
		elapsed := time.Since(cancelledAt)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "57014" {
			t.Fatalf("got %v, want SQLSTATE 57014", err)
		}
		if elapsed > time.Second {
			t.Fatalf("query ended %v after the cancel, want within 1 s", elapsed)
		}
		t.Logf("cancelled after %v", elapsed)
	case <-time.After(5 * time.Second):
		t.Fatal("query still running 5 s after the cancel")
	}
}

// testSlowClientMemory reads 1 GiB of 8 KiB rows at 8 MiB/s and checks the
// proxy's resident memory grows by less than 16 MiB.
func testSlowClientMemory(t *testing.T, cluster *pgtest.Cluster) {
	const rowBytes = 8192
	const rate = 8 * mebibyte // bytes per second
	totalBytes := envBytes(t, "UNDERSTUDY_IT_SLOW_BYTES", 1<<30)
	rows := totalBytes / rowBytes

	proxy := pgtest.StartProxy(t, cluster, nil)
	ctx, cancel := context.WithTimeout(t.Context(), time.Duration(totalBytes/rate)*time.Second+2*time.Minute)
	defer cancel()
	conn, err := pgconn.Connect(ctx, proxy.DSN(""))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx, "SELECT 1").ReadAll(); err != nil {
		t.Fatal(err)
	}
	baseline := proxy.ResidentBytes(t)
	stopWatching := proxy.WatchMemory(t)

	started := time.Now()
	result := conn.ExecParams(ctx, fmt.Sprintf("SELECT repeat('x', %d) FROM generate_series(1, %d)", rowBytes, rows), nil, nil, nil, nil)
	var readBytes, readRows int64
	for result.NextRow() {
		readBytes += int64(len(result.Values()[0]))
		readRows++
		if ahead := time.Duration(float64(readBytes)/rate*float64(time.Second)) - time.Since(started); ahead > 0 {
			time.Sleep(ahead)
		}
	}
	if _, err := result.Close(); err != nil {
		t.Fatal(err)
	}
	peak := stopWatching()
	if readRows != rows {
		t.Fatalf("read %d rows, want %d", readRows, rows)
	}
	growth := peak - baseline
	t.Logf("read %d MiB in %v; resident %d MiB baseline, %d MiB peak, growth %.1f MiB",
		readBytes/mebibyte, time.Since(started).Round(time.Second), baseline/mebibyte, peak/mebibyte, float64(growth)/mebibyte)
	if growth >= 16*mebibyte {
		t.Fatalf("resident memory grew by %.1f MiB, want under 16 MiB", float64(growth)/mebibyte)
	}
}

// testLargeValuesMemory has ten clients each insert and read back a 256 MiB
// bytea value at once. Each value is a Bind and a DataRow larger than
// session.max_decoded_message, so both go through the proxy in chunks. The
// clients stream the values from a generator, so the test process doesn't
// hold them either.
func testLargeValuesMemory(t *testing.T, cluster *pgtest.Cluster) {
	const clients = 10
	valueBytes := envBytes(t, "UNDERSTUDY_IT_LARGE_BYTES", 256*mebibyte)
	proxy := pgtest.StartProxy(t, cluster, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()

	connections := make([]net.Conn, clients)
	for i := range connections {
		connections[i] = hijackedConnection(t, ctx, proxy.DSN(""))
	}
	baseline := proxy.ResidentBytes(t)
	stopWatching := proxy.WatchMemory(t)
	started := time.Now()

	failures := make(chan error, clients)
	var group sync.WaitGroup
	for i, connection := range connections {
		group.Go(func() {
			if err := roundTripLargeValue(ctx, connection, uint64(i), valueBytes); err != nil {
				failures <- fmt.Errorf("client %d: %w", i, err)
			}
		})
	}
	group.Wait()
	close(failures)
	peak := stopWatching()
	for err := range failures {
		t.Error(err)
	}
	growth := peak - baseline
	t.Logf("%d clients x %d MiB in %v; resident %d MiB baseline, %d MiB peak, growth %.1f MiB",
		clients, valueBytes/mebibyte, time.Since(started).Round(time.Second), baseline/mebibyte, peak/mebibyte, float64(growth)/mebibyte)
	if growth >= 32*mebibyte {
		t.Fatalf("resident memory grew by %.1f MiB, want under 32 MiB", float64(growth)/mebibyte)
	}
}

// hijackedConnection authenticates through the proxy with pgconn and returns
// the raw connection, so the test can write and read messages larger than
// it holds in memory.
func hijackedConnection(t *testing.T, ctx context.Context, dsn string) net.Conn {
	t.Helper()
	conn, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "CREATE TEMP TABLE large_value (v bytea)").ReadAll(); err != nil {
		t.Fatal(err)
	}
	hijacked, err := conn.Hijack()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hijacked.Conn.Close() })
	return hijacked.Conn
}

// valueSource returns the reader for a client's value: a ChaCha8 stream, so
// each byte is reproducible without storing the value.
func valueSource(seed uint64, size int64) io.Reader {
	var key [32]byte
	binary.LittleEndian.PutUint64(key[:], seed)
	return io.LimitReader(rand.NewChaCha8(key), size)
}

func roundTripLargeValue(ctx context.Context, connection net.Conn, seed uint64, size int64) error {
	if deadline, hasDeadline := ctx.Deadline(); hasDeadline {
		_ = connection.SetDeadline(deadline)
	}
	writer := bufio.NewWriterSize(connection, 64<<10)
	reader := bufio.NewReaderSize(connection, 64<<10)

	// INSERT INTO large_value VALUES ($1), with $1 streamed in binary.
	parse, err := (&pgproto3.Parse{Query: "INSERT INTO large_value VALUES ($1)", ParameterOIDs: []uint32{17}}).Encode(nil)
	if err != nil {
		return err
	}
	_, _ = writer.Write(parse)
	bodyLength := 4 + 1 + 1 + 2 + 2 + 2 + 4 + size + 2 + 2
	header := []byte{'B'}
	header = binary.BigEndian.AppendUint32(header, uint32(bodyLength))
	header = append(header, 0, 0)                     // portal, statement
	header = binary.BigEndian.AppendUint16(header, 1) // one format code
	header = binary.BigEndian.AppendUint16(header, 1) // binary
	header = binary.BigEndian.AppendUint16(header, 1) // one parameter
	header = binary.BigEndian.AppendUint32(header, uint32(size))
	_, _ = writer.Write(header)
	if _, err := io.Copy(writer, valueSource(seed, size)); err != nil {
		return fmt.Errorf("writing the value: %w", err)
	}
	_, _ = writer.Write([]byte{0, 1, 0, 1}) // one result format: binary
	if err := writeMessages(writer, &pgproto3.Execute{}, &pgproto3.Sync{}); err != nil {
		return err
	}
	if _, err := readUntilReady(reader, nil); err != nil {
		return fmt.Errorf("insert: %w", err)
	}

	// SELECT v, in binary, hashing the DataRow as it arrives.
	if err := writeMessages(writer,
		&pgproto3.Parse{Query: "SELECT v FROM large_value"},
		&pgproto3.Bind{ResultFormatCodes: []int16{1}},
		&pgproto3.Execute{},
		&pgproto3.Sync{},
	); err != nil {
		return err
	}
	received := sha256.New()
	rows, err := readUntilReady(reader, received)
	if err != nil {
		return fmt.Errorf("select: %w", err)
	}
	if rows != 1 {
		return fmt.Errorf("select returned %d rows", rows)
	}
	expected := sha256.New()
	if _, err := io.Copy(expected, valueSource(seed, size)); err != nil {
		return err
	}
	if !bytes.Equal(received.Sum(nil), expected.Sum(nil)) {
		return errors.New("the value read back differs from the value written")
	}
	return nil
}

func writeMessages(writer *bufio.Writer, messages ...pgproto3.FrontendMessage) error {
	var buffer []byte
	for _, message := range messages {
		var err error
		if buffer, err = message.Encode(buffer); err != nil {
			return err
		}
	}
	if _, err := writer.Write(buffer); err != nil {
		return err
	}
	return writer.Flush()
}

// readUntilReady reads backend messages until ReadyForQuery. A DataRow's
// single column is copied into valueHash without being held; any other
// message is read whole. It returns the number of DataRows.
func readUntilReady(reader *bufio.Reader, valueHash io.Writer) (int, error) {
	rows := 0
	header := make([]byte, 5)
	for {
		if _, err := io.ReadFull(reader, header); err != nil {
			return rows, err
		}
		messageType, length := header[0], int64(binary.BigEndian.Uint32(header[1:]))-4
		if messageType == 'D' {
			var columns [6]byte
			if _, err := io.ReadFull(reader, columns[:]); err != nil {
				return rows, err
			}
			valueLength := int64(int32(binary.BigEndian.Uint32(columns[2:])))
			if _, err := io.CopyN(valueHash, reader, valueLength); err != nil {
				return rows, err
			}
			rows++
			continue
		}
		body := make([]byte, length)
		if _, err := io.ReadFull(reader, body); err != nil {
			return rows, err
		}
		switch messageType {
		case 'E':
			var errorResponse pgproto3.ErrorResponse
			_ = errorResponse.Decode(body)
			return rows, fmt.Errorf("server error %s: %s", errorResponse.Code, errorResponse.Message)
		case 'Z':
			return rows, nil
		}
	}
}

// testDrainUnderLoad is G7: 20 clients commit transactions through the proxy
// at 1,000 per second in total; SIGTERM arrives after 30 s. Every ID whose
// COMMIT succeeded must exist on the primary, and no client may see an error
// other than 57P01 or a refused connection.
func testDrainUnderLoad(t *testing.T, cluster *pgtest.Cluster) {
	const clients = 20
	const perClientRate = 50 // transactions per second
	loadTime := 30 * time.Second
	if value := os.Getenv("UNDERSTUDY_IT_DRAIN_AFTER"); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil {
			t.Fatal(err)
		}
		loadTime = parsed
	}
	proxy := pgtest.StartProxy(t, cluster, map[string]any{"drain": map[string]any{"deadline": "20s"}})
	ctx, cancel := context.WithTimeout(t.Context(), loadTime+2*time.Minute)
	defer cancel()

	type clientResult struct {
		committed  []int64
		unexpected []error
		stoppedBy  string
	}
	results := make([]clientResult, clients)
	var group sync.WaitGroup
	for client := range clients {
		conn, err := pgx.Connect(ctx, proxy.DSN(""))
		if err != nil {
			t.Fatalf("client %d connect: %v", client, err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		group.Go(func() {
			result := &results[client]
			ticker := time.NewTicker(time.Second / perClientRate)
			defer ticker.Stop()
			for sequence := int64(1); ; sequence++ {
				<-ticker.C
				id := int64(client)*1_000_000_000 + sequence
				err := commitID(ctx, conn, id, client)
				if err == nil {
					result.committed = append(result.committed, id)
					continue
				}
				var pgErr *pgconn.PgError
				switch {
				case errors.As(err, &pgErr) && pgErr.Code == "57P01":
					result.stoppedBy = "57P01"
				case errors.Is(err, syscall.ECONNREFUSED):
					result.stoppedBy = "refused"
				default:
					result.unexpected = append(result.unexpected, fmt.Errorf("id %d: %w", id, err))
					result.stoppedBy = "error"
				}
				return
			}
		})
	}

	time.Sleep(loadTime)
	signalledAt := time.Now()
	proxy.Signal(t, syscall.SIGTERM)
	group.Wait()
	clientsClosedAfter := time.Since(signalledAt)
	exitCode := proxy.WaitExit(t, 30*time.Second)
	if exitCode != 0 {
		t.Errorf("proxy exit code %d, want 0", exitCode)
	}
	checkReportAccounting(t, proxy.FinalReport(t))

	var committed []int64
	stopCounts := map[string]int{}
	for client, result := range results {
		committed = append(committed, result.committed...)
		stopCounts[result.stoppedBy]++
		for _, err := range result.unexpected {
			t.Errorf("client %d: unexpected error: %v", client, err)
		}
	}
	check, err := pgx.Connect(ctx, cluster.PrimaryDSN(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = check.Close(context.Background()) }()
	var found int
	if err := check.QueryRow(ctx, "SELECT count(*) FROM drain_ids WHERE id = ANY($1)", committed).Scan(&found); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d transactions committed in %v (%.0f per second); clients closed %v after SIGTERM; stopped by %v",
		len(committed), loadTime, float64(len(committed))/loadTime.Seconds(), clientsClosedAfter.Round(time.Millisecond), stopCounts)
	if found != len(committed) {
		t.Fatalf("%d of %d committed IDs are on the primary", found, len(committed))
	}
}

// checkReportAccounting checks the final report's accounting identity:
// across the warm-up and the steady state, every statement seen was
// shadowed, skipped or dropped, so the drain counted each one once.
func checkReportAccounting(t *testing.T, final report.Report) {
	t.Helper()
	if final.Interim {
		t.Error("the final report is marked interim")
	}
	seen := final.Counts.Seen + final.Warmup.Seen
	decided := final.Counts.Shadowed + final.Warmup.Shadowed
	for _, counts := range []report.Counts{final.Counts, final.Warmup} {
		for _, count := range counts.Skipped {
			decided += count
		}
		for _, count := range counts.Dropped {
			decided += count
		}
	}
	if seen == 0 {
		t.Error("the final report counted no statements")
	}
	if seen != decided {
		t.Errorf("report counts %d statements seen and %d shadowed, skipped or dropped", seen, decided)
	}
	t.Logf("report %s: verdict %s %v, %d statements seen", final.Run.ID, final.Verdict.Result, final.Verdict.Reasons, seen)
}

func commitID(ctx context.Context, conn *pgx.Conn, id int64, client int) error {
	transaction, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	if _, err := transaction.Exec(ctx, "INSERT INTO drain_ids (id, client) VALUES ($1, $2)", id, client); err != nil {
		_ = transaction.Rollback(context.Background())
		return err
	}
	return transaction.Commit(ctx)
}
