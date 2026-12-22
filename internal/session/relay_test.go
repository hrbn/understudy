package session

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"math/rand/v2"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/frontend"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/testutil"
	"github.com/hrbn/understudy/internal/wire"
)

const (
	fakeProcessID = 4242
	maxDecoded    = 1 << 20
)

var fakePrimarySecret = []byte{9, 8, 7, 6}

// fakePrimary speaks just enough of the protocol for relay tests. After
// startup it hands each frontend message to onMessage, which reads the body
// itself so large messages can be streamed.
type fakePrimary struct {
	listener   net.Listener
	onMessage  func(messageType byte, bodyLength int, body *bufio.Reader, reply *bufio.Writer) error
	terminated chan struct{}
	closed     chan struct{}
}

func startFakePrimary(t *testing.T, onMessage func(byte, int, *bufio.Reader, *bufio.Writer) error) *fakePrimary {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	primary := &fakePrimary{listener: listener, onMessage: onMessage, terminated: make(chan struct{}, 1), closed: make(chan struct{}, 1)}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() {
			_ = conn.Close()
			primary.closed <- struct{}{}
		}()
		primary.serve(conn)
	}()
	return primary
}

func (p *fakePrimary) serve(conn net.Conn) {
	reader := bufio.NewReaderSize(conn, 32<<10)
	writer := bufio.NewWriterSize(conn, 32<<10)
	lengthBytes := make([]byte, 4)
	if _, err := io.ReadFull(reader, lengthBytes); err != nil {
		return
	}
	if _, err := io.CopyN(io.Discard, reader, int64(binary.BigEndian.Uint32(lengthBytes))-4); err != nil {
		return
	}
	for _, message := range []pgproto3.BackendMessage{
		&pgproto3.AuthenticationOk{},
		&pgproto3.ParameterStatus{Name: "TimeZone", Value: "UTC"},
		&pgproto3.BackendKeyData{ProcessID: fakeProcessID, SecretKey: fakePrimarySecret},
		&pgproto3.ReadyForQuery{TxStatus: 'I'},
	} {
		writeMessage(writer, message)
	}
	_ = writer.Flush()
	header := make([]byte, 5)
	for {
		if _, err := io.ReadFull(reader, header); err != nil {
			return
		}
		bodyLength := int(binary.BigEndian.Uint32(header[1:5])) - 4
		if header[0] == 'X' {
			p.terminated <- struct{}{}
			return
		}
		if err := p.onMessage(header[0], bodyLength, reader, writer); err != nil {
			return
		}
		if err := writer.Flush(); err != nil {
			return
		}
	}
}

func writeMessage(writer io.Writer, message pgproto3.BackendMessage) {
	encoded, err := message.Encode(nil)
	if err != nil {
		panic(err)
	}
	_, _ = writer.Write(encoded)
}

// answerQueries replies to each Query with one row and ReadyForQuery I, and
// to Sync with ReadyForQuery, skipping other bodies.
func answerQueries(messageType byte, bodyLength int, body *bufio.Reader, reply *bufio.Writer) error {
	if _, err := io.CopyN(io.Discard, body, int64(bodyLength)); err != nil {
		return err
	}
	switch messageType {
	case 'Q':
		writeMessage(reply, rowDescription("a"))
		writeMessage(reply, textRow("1"))
		writeMessage(reply, complete("SELECT 1"))
		writeMessage(reply, readyFor('I'))
	case 'S':
		writeMessage(reply, readyFor('I'))
	}
	return nil
}

type sessionFixture struct {
	server   *Server
	records  *testutil.RecordingRecordSink
	outcomes *testutil.RecordingOutcomes
	sessions chan *Session
	client   net.Conn
	reader   *bufio.Reader
	done     chan struct{}
}

// registry hands each session to the test so it can be drained.
type channelRegistry struct{ sessions chan *Session }

func (r channelRegistry) Add(_ uint64, drainer model.Drainer) { r.sessions <- drainer.(*Session) }
func (r channelRegistry) Remove(uint64)                       {}

func startSession(t *testing.T, primary *fakePrimary, configure func(*Server)) *sessionFixture {
	t.Helper()
	fixture := &sessionFixture{
		records:  &testutil.RecordingRecordSink{},
		outcomes: &testutil.RecordingOutcomes{},
		sessions: make(chan *Session, 1),
		done:     make(chan struct{}),
	}
	address := "127.0.0.1:1"
	if primary != nil {
		address = primary.listener.Addr().String()
	}
	fixture.server = &Server{
		Dialer:                 frontend.PrimaryDialer{Address: address, Timeout: 2 * time.Second},
		Cancels:                frontend.NewCancelKeys(frontend.PrimaryDialer{Address: address}),
		Records:                fixture.records,
		Outcomes:               fixture.outcomes,
		PrimaryTime:            &testutil.PrimaryTimeTotal{},
		Registry:               channelRegistry{fixture.sessions},
		MaxDecoded:             maxDecoded,
		MaxRecordBytes:         64 << 10,
		CanonicalMaxValueBytes: 4096,
	}
	if configure != nil {
		configure(fixture.server)
	}
	proxySide, clientSide := tcpPair(t)
	go func() {
		defer close(fixture.done)
		fixture.server.Serve(proxySide, wire.NewReader(proxySide, proxySide, maxDecoded), model.StartupInfo{
			Parameters: []model.Setting{{Name: "user", Value: "app"}, {Name: "database", Value: "app"}},
		})
	}()
	fixture.client = clientSide
	fixture.reader = bufio.NewReaderSize(clientSide, 32<<10)
	t.Cleanup(func() { _ = clientSide.Close() })
	return fixture
}

func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, _ := listener.Accept()
		accepted <- conn
	}()
	var dialer net.Dialer
	clientSide, err := dialer.DialContext(t.Context(), "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return <-accepted, clientSide
}

func (f *sessionFixture) send(t *testing.T, messages ...pgproto3.FrontendMessage) {
	t.Helper()
	for _, message := range messages {
		encoded, err := message.Encode(nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.client.Write(encoded); err != nil {
			t.Fatal(err)
		}
	}
}

// receivedMessage is a backend message the test client read. Only the
// types tests check are decoded.
type receivedMessage struct {
	messageType byte
	errorBody   *pgproto3.ErrorResponse
	keyData     *pgproto3.BackendKeyData
}

// receive reads backend messages until one of type until. It reads straight
// from the fixture's buffered reader, so raw reads can follow.
func (f *sessionFixture) receive(t *testing.T, until byte) []receivedMessage {
	t.Helper()
	_ = f.client.SetReadDeadline(time.Now().Add(10 * time.Second))
	messages := []receivedMessage{}
	header := make([]byte, 5)
	for {
		if _, err := io.ReadFull(f.reader, header); err != nil {
			t.Fatalf("receive: %v (after %d messages)", err, len(messages))
		}
		body := make([]byte, binary.BigEndian.Uint32(header[1:5])-4)
		if _, err := io.ReadFull(f.reader, body); err != nil {
			t.Fatalf("receive body: %v", err)
		}
		received := receivedMessage{messageType: header[0]}
		switch header[0] {
		case 'E':
			received.errorBody = &pgproto3.ErrorResponse{}
			if err := received.errorBody.Decode(body); err != nil {
				t.Fatal(err)
			}
		case 'K':
			received.keyData = &pgproto3.BackendKeyData{}
			if err := received.keyData.Decode(body); err != nil {
				t.Fatal(err)
			}
		}
		messages = append(messages, received)
		if header[0] == until {
			return messages
		}
	}
}

func lastError(t *testing.T, messages []receivedMessage) *pgproto3.ErrorResponse {
	t.Helper()
	last := messages[len(messages)-1]
	if last.errorBody == nil {
		t.Fatalf("last message %q isn't an ErrorResponse", last.messageType)
	}
	return last.errorBody
}

func (f *sessionFixture) waitDone(t *testing.T) {
	t.Helper()
	select {
	case <-f.done:
	case <-time.After(10 * time.Second):
		t.Fatalf("session didn't end")
	}
}

func TestRelayQueryAndCancelKey(t *testing.T) {
	primary := startFakePrimary(t, answerQueries)
	fixture := startSession(t, primary, nil)
	startup := fixture.receive(t, 'Z')
	var keyData *pgproto3.BackendKeyData
	for _, message := range startup {
		if message.keyData != nil {
			keyData = message.keyData
		}
	}
	if keyData == nil || keyData.ProcessID != fakeProcessID || bytes.Equal(keyData.SecretKey, fakePrimarySecret) {
		t.Fatalf("BackendKeyData = %+v; want the primary's process ID and a new secret", keyData)
	}
	if fixture.server.Cancels.Len() != 1 {
		t.Fatalf("cancel key not issued")
	}

	fixture.send(t, &pgproto3.Query{String: "SELECT 1"})
	fixture.receive(t, 'Z')
	fixture.send(t, &pgproto3.Terminate{})
	fixture.waitDone(t)
	select {
	case <-primary.terminated:
	case <-time.After(5 * time.Second):
		t.Fatalf("Terminate didn't reach the primary")
	}
	if statements := fixture.records.Statements(); len(statements) != 1 || statements[0].SQL != "SELECT 1" {
		t.Fatalf("records = %+v", statements)
	}
	if final := fixture.records.Final(); len(final) != 1 || final[0].Kind != model.RecordSessionEnd {
		t.Fatalf("end-of-session record = %+v", final)
	}
	if fixture.server.Cancels.Len() != 0 {
		t.Errorf("cancel key left after the session ended")
	}
}

func TestPrimaryUnreachable(t *testing.T) {
	fixture := startSession(t, nil, nil)
	errorMessage := lastError(t, fixture.receive(t, 'E'))
	if errorMessage.Code != "08001" || errorMessage.Severity != "FATAL" {
		t.Fatalf("got %+v, want FATAL 08001", errorMessage)
	}
	fixture.waitDone(t)
}

func TestDrainClosesIdleSession(t *testing.T) {
	primary := startFakePrimary(t, answerQueries)
	fixture := startSession(t, primary, nil)
	fixture.receive(t, 'Z')
	session := <-fixture.sessions
	session.Drain(time.Now().Add(10 * time.Second))

	errorMessage := lastError(t, fixture.receive(t, 'E'))
	if errorMessage.Code != "57P01" {
		t.Fatalf("got %+v, want FATAL 57P01", errorMessage)
	}
	select {
	case <-primary.terminated:
	case <-time.After(5 * time.Second):
		t.Fatalf("the primary didn't get Terminate")
	}
	fixture.waitDone(t)
}

func TestDrainWaitsForTransactionThenForces(t *testing.T) {
	primary := startFakePrimary(t, func(messageType byte, bodyLength int, body *bufio.Reader, reply *bufio.Writer) error {
		if _, err := io.CopyN(io.Discard, body, int64(bodyLength)); err != nil {
			return err
		}
		if messageType == 'Q' {
			writeMessage(reply, complete("BEGIN"))
			writeMessage(reply, readyFor('T'))
		}
		return nil
	})
	fixture := startSession(t, primary, nil)
	fixture.receive(t, 'Z')
	fixture.send(t, &pgproto3.Query{String: "BEGIN"})
	fixture.receive(t, 'Z')
	session := <-fixture.sessions

	started := time.Now()
	session.Drain(time.Now().Add(300 * time.Millisecond))
	messages := fixture.receive(t, 'E')
	if waited := time.Since(started); waited < 250*time.Millisecond {
		t.Fatalf("a session in a transaction closed after %v, before the drain deadline", waited)
	}
	if errorMessage := lastError(t, messages); errorMessage.Code != "57P01" {
		t.Fatalf("got %+v, want 57P01", errorMessage)
	}
	fixture.waitDone(t)
}

func TestTooLargeStubReachesTheSink(t *testing.T) {
	primary := startFakePrimary(t, answerQueries)
	fixture := startSession(t, primary, func(server *Server) { server.MaxRecordBytes = 64 })
	fixture.receive(t, 'Z')
	fixture.send(t, &pgproto3.Query{String: "SELECT 1 /* " + string(bytes.Repeat([]byte("x"), 100)) + " */"})
	fixture.receive(t, 'Z')
	fixture.send(t, &pgproto3.Terminate{})
	fixture.waitDone(t)
	if statements := fixture.records.Statements(); len(statements) != 1 || statements[0].Reason != outcome.TooLarge {
		t.Fatalf("records = %+v", statements)
	}
}

// heapWatcher samples HeapInuse and keeps the peak.
type heapWatcher struct {
	baseline uint64
	peak     atomic.Uint64
	stop     chan struct{}
	stopped  sync.WaitGroup
}

func watchHeap() *heapWatcher {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	watcher := &heapWatcher{baseline: stats.HeapInuse, stop: make(chan struct{})}
	watcher.peak.Store(stats.HeapInuse)
	watcher.stopped.Go(func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-watcher.stop:
				return
			case <-ticker.C:
				var sample runtime.MemStats
				runtime.ReadMemStats(&sample)
				if sample.HeapInuse > watcher.peak.Load() {
					watcher.peak.Store(sample.HeapInuse)
				}
			}
		}
	})
	return watcher
}

func (w *heapWatcher) growth() uint64 {
	close(w.stop)
	w.stopped.Wait()
	return w.peak.Load() - w.baseline
}

func TestSlowClientKeepsMemoryFlat(t *testing.T) {
	if testing.Short() {
		t.Skip("reads 80 MB at 8 MiB/s")
	}
	const rows, rowBytes = 10_000, 8 << 10
	value := bytes.Repeat([]byte{'v'}, rowBytes)
	primary := startFakePrimary(t, func(messageType byte, bodyLength int, body *bufio.Reader, reply *bufio.Writer) error {
		if _, err := io.CopyN(io.Discard, body, int64(bodyLength)); err != nil {
			return err
		}
		if messageType != 'Q' {
			return nil
		}
		writeMessage(reply, rowDescription("payload"))
		row := &pgproto3.DataRow{Values: [][]byte{value}}
		encoded, _ := row.Encode(nil)
		for range rows {
			if _, err := reply.Write(encoded); err != nil {
				return err
			}
		}
		writeMessage(reply, complete("SELECT 10000"))
		writeMessage(reply, readyFor('I'))
		return nil
	})
	fixture := startSession(t, primary, nil)
	fixture.receive(t, 'Z')
	watcher := watchHeap()
	fixture.send(t, &pgproto3.Query{String: "SELECT payload FROM big"})
	fixture.receive(t, 'T')

	// Read at 8 MiB/s in 64 KiB steps, with no per-message allocation.
	const step = 64 << 10
	buffer := make([]byte, step)
	expected := int64(rows) * int64(rowBytes+11)
	var received int64
	started := time.Now()
	_ = fixture.client.SetReadDeadline(time.Now().Add(60 * time.Second))
	for received < expected {
		count, err := io.ReadFull(fixture.reader, buffer[:min(step, int(expected-received))])
		received += int64(count)
		if err != nil {
			t.Fatalf("read after %d bytes: %v", received, err)
		}
		due := started.Add(time.Duration(float64(received) / (8 << 20) * float64(time.Second)))
		time.Sleep(time.Until(due))
	}
	growth := watcher.growth()
	fixture.receive(t, 'Z')
	t.Logf("read %d MB in %v, heap growth %d KiB", received>>20, time.Since(started).Round(time.Millisecond), growth>>10)
	if growth > 4<<20 {
		t.Fatalf("heap grew %d KiB, want under 4096", growth>>10)
	}
	fixture.send(t, &pgproto3.Terminate{})
	fixture.waitDone(t)
	if statements := fixture.records.Statements(); len(statements) != 1 || statements[0].Digest.RowCount != rows {
		t.Fatalf("records = %+v", statements)
	}
}

// patternReader yields size deterministic bytes.
func patternReader(size int64) io.Reader {
	source := rand.NewChaCha8([32]byte{7})
	return io.LimitReader(source, size)
}

func TestLargeValuePassesThroughBothDirections(t *testing.T) {
	const valueSize = 64 << 20
	primaryReceived := sha256.New()
	primary := startFakePrimary(t, func(messageType byte, bodyLength int, body *bufio.Reader, reply *bufio.Writer) error {
		switch messageType {
		case 'B':
			// portal "", statement "", 0 formats, 1 parameter, length, value, 0 result formats
			prefix := make([]byte, 2+2+2+4)
			if _, err := io.ReadFull(body, prefix); err != nil {
				return err
			}
			if _, err := io.CopyN(primaryReceived, body, valueSize); err != nil {
				return err
			}
			if _, err := io.CopyN(io.Discard, body, int64(bodyLength-len(prefix)-valueSize)); err != nil {
				return err
			}
			writeMessage(reply, &pgproto3.BindComplete{})
		case 'E':
			if _, err := io.CopyN(io.Discard, body, int64(bodyLength)); err != nil {
				return err
			}
			header := []byte{'D', 0, 0, 0, 0, 0, 1, 0, 0, 0, 0}
			binary.BigEndian.PutUint32(header[1:5], uint32(4+2+4+valueSize))
			binary.BigEndian.PutUint32(header[7:11], valueSize)
			if _, err := reply.Write(header); err != nil {
				return err
			}
			if _, err := io.Copy(reply, patternReader(valueSize)); err != nil {
				return err
			}
			writeMessage(reply, complete("SELECT 1"))
		default:
			if _, err := io.CopyN(io.Discard, body, int64(bodyLength)); err != nil {
				return err
			}
			switch messageType {
			case 'P':
				writeMessage(reply, &pgproto3.ParseComplete{})
			case 'S':
				writeMessage(reply, readyFor('I'))
			}
		}
		return nil
	})
	fixture := startSession(t, primary, nil)
	fixture.receive(t, 'Z')
	watcher := watchHeap()

	fixture.send(t, &pgproto3.Parse{Query: "SELECT $1::bytea"})
	bindHeader := binary.BigEndian.AppendUint32([]byte{'B'}, uint32(4+1+1+2+2+4+valueSize+2))
	bindHeader = append(bindHeader, 0, 0, 0, 0, 0, 1)
	bindHeader = binary.BigEndian.AppendUint32(bindHeader, valueSize)
	sendErr := make(chan error, 1)
	go func() {
		writer := bufio.NewWriterSize(fixture.client, 32<<10)
		_, _ = writer.Write(bindHeader)
		_, err := io.Copy(writer, patternReader(valueSize))
		if err == nil {
			_, err = writer.Write([]byte{0, 0})
		}
		for _, message := range []pgproto3.FrontendMessage{&pgproto3.Execute{}, &pgproto3.Sync{}} {
			encoded, _ := message.Encode(nil)
			_, _ = writer.Write(encoded)
		}
		if err == nil {
			err = writer.Flush()
		}
		sendErr <- err
	}()

	// ParseComplete, BindComplete, then the large DataRow streamed.
	_ = fixture.client.SetReadDeadline(time.Now().Add(60 * time.Second))
	header := make([]byte, 5)
	clientReceived := sha256.New()
	for {
		if _, err := io.ReadFull(fixture.reader, header); err != nil {
			t.Fatal(err)
		}
		length := int64(binary.BigEndian.Uint32(header[1:5])) - 4
		if header[0] != 'D' {
			if _, err := io.CopyN(io.Discard, fixture.reader, length); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if _, err := io.CopyN(io.Discard, fixture.reader, 6); err != nil {
			t.Fatal(err)
		}
		if _, err := io.CopyN(clientReceived, fixture.reader, valueSize); err != nil {
			t.Fatal(err)
		}
		break
	}
	fixture.receive(t, 'Z')
	if err := <-sendErr; err != nil {
		t.Fatal(err)
	}
	growth := watcher.growth()
	t.Logf("heap growth %d KiB", growth>>10)

	want := sha256.New()
	_, _ = io.Copy(want, patternReader(valueSize))
	if !bytes.Equal(primaryReceived.Sum(nil), want.Sum(nil)) {
		t.Errorf("the value reached the primary changed")
	}
	if !bytes.Equal(clientReceived.Sum(nil), want.Sum(nil)) {
		t.Errorf("the value reached the client changed")
	}
	if growth > 4<<20 {
		t.Errorf("heap grew %d KiB, want under 4096", growth>>10)
	}
	fixture.send(t, &pgproto3.Terminate{})
	fixture.waitDone(t)
	if statements := fixture.records.Statements(); len(statements) != 1 || statements[0].Reason != outcome.LargeMessage {
		t.Fatalf("records = %+v", statements)
	}
}

func TestClientDisconnectEndsSession(t *testing.T) {
	primary := startFakePrimary(t, answerQueries)
	fixture := startSession(t, primary, nil)
	fixture.receive(t, 'Z')
	_ = fixture.client.Close()
	fixture.waitDone(t)
	select {
	case <-primary.closed:
	case <-time.After(5 * time.Second):
		t.Fatalf("the primary connection stayed open")
	}
}

// countingConn counts Read calls on the proxy's side of the client
// connection.
type countingConn struct {
	net.Conn
	reads atomic.Int64
}

func (c *countingConn) Read(target []byte) (int, error) {
	c.reads.Add(1)
	return c.Conn.Read(target)
}

// transactionPrimary answers BEGIN with ReadyForQuery T and COMMIT with I,
// and records every message type it receives.
func transactionPrimary(t *testing.T) (*fakePrimary, *sync.Map) {
	t.Helper()
	received := &sync.Map{}
	primary := startFakePrimary(t, func(messageType byte, bodyLength int, body *bufio.Reader, reply *bufio.Writer) error {
		content := make([]byte, bodyLength)
		if _, err := io.ReadFull(body, content); err != nil {
			return err
		}
		received.Store(string(messageType)+string(content), true)
		if messageType != 'Q' {
			return nil
		}
		if bytes.HasPrefix(content, []byte("COMMIT")) {
			writeMessage(reply, complete("COMMIT"))
			writeMessage(reply, readyFor('I'))
			return nil
		}
		writeMessage(reply, complete("BEGIN"))
		writeMessage(reply, readyFor('T'))
		return nil
	})
	return primary, received
}

func startCountedSession(t *testing.T, primary *fakePrimary) (*sessionFixture, *countingConn) {
	t.Helper()
	fixture := &sessionFixture{
		records: &testutil.RecordingRecordSink{}, outcomes: &testutil.RecordingOutcomes{},
		sessions: make(chan *Session, 1), done: make(chan struct{}),
	}
	address := primary.listener.Addr().String()
	fixture.server = &Server{
		Dialer: frontend.PrimaryDialer{Address: address}, Cancels: frontend.NewCancelKeys(frontend.PrimaryDialer{Address: address}),
		Records: fixture.records, Outcomes: fixture.outcomes, PrimaryTime: &testutil.PrimaryTimeTotal{},
		Registry: channelRegistry{fixture.sessions}, MaxDecoded: maxDecoded, MaxRecordBytes: 64 << 10, CanonicalMaxValueBytes: 4096,
	}
	proxySide, clientSide := tcpPair(t)
	counted := &countingConn{Conn: proxySide}
	go func() {
		defer close(fixture.done)
		fixture.server.Serve(counted, wire.NewReader(counted, counted, maxDecoded), model.StartupInfo{})
	}()
	fixture.client, fixture.reader = clientSide, bufio.NewReaderSize(clientSide, 32<<10)
	t.Cleanup(func() { _ = clientSide.Close() })
	return fixture, counted
}

func TestDrainingTransactionDoesNotSpin(t *testing.T) {
	primary, _ := transactionPrimary(t)
	fixture, counted := startCountedSession(t, primary)
	fixture.receive(t, 'Z')
	fixture.send(t, &pgproto3.Query{String: "BEGIN"})
	fixture.receive(t, 'Z')
	session := <-fixture.sessions

	before := counted.reads.Load()
	session.Drain(time.Now().Add(400 * time.Millisecond))
	time.Sleep(300 * time.Millisecond)
	if reads := counted.reads.Load() - before; reads >= 10 {
		t.Fatalf("%d read calls while waiting in a transaction, want under 10", reads)
	}
	if errorMessage := lastError(t, fixture.receive(t, 'E')); errorMessage.Code != "57P01" {
		t.Fatalf("got %+v, want 57P01", errorMessage)
	}
	fixture.waitDone(t)
}

func TestCommitDuringDrainClosesOnTheNextWakeUp(t *testing.T) {
	primary, _ := transactionPrimary(t)
	fixture, _ := startCountedSession(t, primary)
	fixture.receive(t, 'Z')
	fixture.send(t, &pgproto3.Query{String: "BEGIN"})
	fixture.receive(t, 'Z')
	session := <-fixture.sessions

	session.Drain(time.Now().Add(30 * time.Second))
	fixture.send(t, &pgproto3.Query{String: "COMMIT"})
	started := time.Now()
	fixture.receive(t, 'Z')
	if errorMessage := lastError(t, fixture.receive(t, 'E')); errorMessage.Code != "57P01" {
		t.Fatalf("got %+v, want 57P01", errorMessage)
	}
	if waited := time.Since(started); waited > 2*time.Second {
		t.Fatalf("closed %v after the commit; it should close on the wake-up after ReadyForQuery I", waited)
	}
	fixture.waitDone(t)
}

func TestMessageAfterCloseDecisionNeverReachesThePrimary(t *testing.T) {
	primary, received := transactionPrimary(t)
	fixture, _ := startCountedSession(t, primary)
	fixture.receive(t, 'Z')
	session := <-fixture.sessions

	session.Drain(time.Now().Add(30 * time.Second))
	fixture.send(t, &pgproto3.Query{String: "SELECT 'late'"})
	if errorMessage := lastError(t, fixture.receive(t, 'E')); errorMessage.Code != "57P01" {
		t.Fatalf("got %+v, want 57P01", errorMessage)
	}
	fixture.waitDone(t)
	received.Range(func(key, _ any) bool {
		if strings.Contains(key.(string), "late") {
			t.Errorf("a message sent after the close decision reached the primary")
		}
		return true
	})
}
