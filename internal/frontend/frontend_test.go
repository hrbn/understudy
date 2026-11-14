package frontend

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/testutil"
	"github.com/hrbn/understudy/internal/wire"
)

// recordingHandler keeps the startup info of each served session and
// answers with one byte so the client knows it was served.
type recordingHandler struct {
	mu       sync.Mutex
	startups []model.StartupInfo
	served   chan struct{}
}

func (h *recordingHandler) Serve(conn net.Conn, _ *wire.Reader, startup model.StartupInfo) {
	defer func() { _ = conn.Close() }()
	h.mu.Lock()
	h.startups = append(h.startups, startup)
	h.mu.Unlock()
	_, _ = conn.Write([]byte{'!'})
	h.served <- struct{}{}
}

type frontendFixture struct {
	address   string
	clientTLS *tls.Config
	handler   *recordingHandler
	cancels   *CancelKeys
	// cancelRequests receives each CancelRequest the fake primary reads.
	cancelRequests chan []byte
}

func startFrontend(t *testing.T) *frontendFixture {
	t.Helper()
	certs, err := testutil.GenerateCertificates([]string{"localhost", "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := tls.X509KeyPair(certs.ServerCert, certs.ServerKey)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(certs.CA)

	fixture := &frontendFixture{
		clientTLS:      &tls.Config{RootCAs: roots, ServerName: "localhost", MinVersion: tls.VersionTLS12},
		handler:        &recordingHandler{served: make(chan struct{}, 10)},
		cancelRequests: make(chan []byte, 10),
	}
	var listenConfig net.ListenConfig
	primary, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = primary.Close() })
	go func() {
		for {
			conn, err := primary.Accept()
			if err != nil {
				return
			}
			request := make([]byte, 16)
			if _, err := io.ReadFull(conn, request); err == nil {
				fixture.cancelRequests <- request
			}
			_ = conn.Close()
		}
	}()
	fixture.cancels = NewCancelKeys(PrimaryDialer{Address: primary.Addr().String()})

	listener := &Listener{
		TLS: &tls.Config{
			Certificates: []tls.Certificate{certificate},
			MinVersion:   tls.VersionTLS12,
			NextProtos:   []string{alpnProtocol},
		},
		Handler:        fixture.handler,
		Cancels:        fixture.cancels,
		MaxDecoded:     1 << 20,
		StartupTimeout: 5 * time.Second,
	}
	socket, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fixture.address = socket.Addr().String()
	go func() { _ = listener.Serve(socket) }()
	t.Cleanup(func() { _ = listener.Close() })
	return fixture
}

func (f *frontendFixture) dial(t *testing.T) net.Conn {
	t.Helper()
	var dialer net.Dialer
	conn, err := dialer.DialContext(t.Context(), "tcp", f.address)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// upgrade sends SSLRequest, expects 'S' and runs the client handshake.
func (f *frontendFixture) upgrade(t *testing.T, conn net.Conn) *tls.Conn {
	t.Helper()
	if _, err := conn.Write(untyped(8, sslRequestCode)); err != nil {
		t.Fatal(err)
	}
	answer := make([]byte, 1)
	if _, err := io.ReadFull(conn, answer); err != nil || answer[0] != 'S' {
		t.Fatalf("SSLRequest answer %q, err %v", answer, err)
	}
	tlsConn := tls.Client(conn, f.clientTLS)
	if err := tlsConn.HandshakeContext(t.Context()); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	return tlsConn
}

func untyped(length, code uint32) []byte {
	message := make([]byte, 8)
	binary.BigEndian.PutUint32(message[:4], length)
	binary.BigEndian.PutUint32(message[4:], code)
	return message
}

func startupBytes(minor uint16, parameters ...string) []byte {
	body := binary.BigEndian.AppendUint32(nil, 3<<16|uint32(minor))
	for _, text := range parameters {
		body = append(body, text...)
		body = append(body, 0)
	}
	body = append(body, 0)
	return append(binary.BigEndian.AppendUint32(nil, uint32(len(body)+4)), body...)
}

// readServed waits for the handler's '!' byte.
func (f *frontendFixture) readServed(t *testing.T, conn io.Reader) model.StartupInfo {
	t.Helper()
	answer := make([]byte, 1)
	if _, err := io.ReadFull(conn, answer); err != nil || answer[0] != '!' {
		t.Fatalf("not served: %q %v", answer, err)
	}
	<-f.handler.served
	f.handler.mu.Lock()
	defer f.handler.mu.Unlock()
	return f.handler.startups[len(f.handler.startups)-1]
}

// readBackend decodes one backend message.
func readBackend(t *testing.T, conn io.Reader) pgproto3.BackendMessage {
	t.Helper()
	frontend := pgproto3.NewFrontend(conn, io.Discard)
	message, err := frontend.Receive()
	if err != nil {
		t.Fatalf("receive: %v", err)
	}
	return message
}

func expectClosed(t *testing.T, conn io.Reader) {
	t.Helper()
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatalf("connection still open")
	}
}

func TestSSLRequestThenStartup(t *testing.T) {
	fixture := startFrontend(t)
	tlsConn := fixture.upgrade(t, fixture.dial(t))
	if _, err := tlsConn.Write(startupBytes(0, "user", "app", "database", "app", "options", "-c search_path=x --DateStyle=ISO")); err != nil {
		t.Fatal(err)
	}
	startup := fixture.readServed(t, tlsConn)
	if user, _ := startup.Parameter("user"); user != "app" {
		t.Errorf("user = %q", user)
	}
	want := []model.Setting{{Name: "search_path", Value: "x"}, {Name: "DateStyle", Value: "ISO"}}
	if !slices.Equal(startup.Options, want) {
		t.Errorf("options = %v, want %v", startup.Options, want)
	}
	if startup.IsDirectTLS {
		t.Errorf("IsDirectTLS set for SSLRequest")
	}
}

func TestPlainBytesAfterSSLRequestFailHandshake(t *testing.T) {
	fixture := startFrontend(t)
	conn := fixture.dial(t)
	stream := append(untyped(8, sslRequestCode), startupBytes(0, "user", "app")...)
	if _, err := conn.Write(stream); err != nil {
		t.Fatal(err)
	}
	answer := make([]byte, 1)
	if _, err := io.ReadFull(conn, answer); err != nil || answer[0] != 'S' {
		t.Fatalf("SSLRequest answer %q, err %v", answer, err)
	}
	rest, _ := io.ReadAll(conn)
	if bytes.Contains(rest, []byte{'!'}) || bytes.HasPrefix(rest, []byte{'E'}) {
		t.Fatalf("plain-text bytes after SSLRequest were served: %q", rest)
	}
	if len(fixture.handler.served) != 0 {
		t.Fatalf("handler ran")
	}
}

func TestDirectTLS(t *testing.T) {
	fixture := startFrontend(t)
	config := fixture.clientTLS.Clone()
	config.NextProtos = []string{alpnProtocol}
	tlsConn := tls.Client(fixture.dial(t), config)
	if _, err := tlsConn.Write(startupBytes(0, "user", "app")); err != nil {
		t.Fatal(err)
	}
	if startup := fixture.readServed(t, tlsConn); !startup.IsDirectTLS {
		t.Errorf("IsDirectTLS not set")
	}
}

func TestDirectTLSWithoutALPNIsClosed(t *testing.T) {
	fixture := startFrontend(t)
	tlsConn := tls.Client(fixture.dial(t), fixture.clientTLS)
	if err := tlsConn.HandshakeContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, _ = tlsConn.Write(startupBytes(0, "user", "app"))
	expectClosed(t, tlsConn)
}

func TestGSSENCRefusedThenSSL(t *testing.T) {
	fixture := startFrontend(t)
	conn := fixture.dial(t)
	if _, err := conn.Write(untyped(8, gssencRequestCode)); err != nil {
		t.Fatal(err)
	}
	answer := make([]byte, 1)
	if _, err := io.ReadFull(conn, answer); err != nil || answer[0] != 'N' {
		t.Fatalf("GSSENCRequest answer %q, err %v", answer, err)
	}
	tlsConn := fixture.upgrade(t, conn)
	if _, err := tlsConn.Write(startupBytes(0, "user", "app")); err != nil {
		t.Fatal(err)
	}
	fixture.readServed(t, tlsConn)
}

func TestRefusals(t *testing.T) {
	cases := []struct {
		name       string
		parameters []string
		code       string
	}{
		{"replication", []string{"user", "app", "replication", "database"}, "0A000"},
		{"replication true", []string{"user", "app", "replication", "true"}, "0A000"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fixture := startFrontend(t)
			tlsConn := fixture.upgrade(t, fixture.dial(t))
			if _, err := tlsConn.Write(startupBytes(0, testCase.parameters...)); err != nil {
				t.Fatal(err)
			}
			message, isError := readBackend(t, tlsConn).(*pgproto3.ErrorResponse)
			if !isError || message.Code != testCase.code || message.Severity != "FATAL" {
				t.Fatalf("got %#v, want FATAL %s", message, testCase.code)
			}
		})
	}
}

func TestReplicationFalseIsServed(t *testing.T) {
	fixture := startFrontend(t)
	tlsConn := fixture.upgrade(t, fixture.dial(t))
	if _, err := tlsConn.Write(startupBytes(0, "user", "app", "replication", "false")); err != nil {
		t.Fatal(err)
	}
	fixture.readServed(t, tlsConn)
}

func TestPlainStartupRefused(t *testing.T) {
	fixture := startFrontend(t)
	conn := fixture.dial(t)
	if _, err := conn.Write(startupBytes(0, "user", "app")); err != nil {
		t.Fatal(err)
	}
	message, isError := readBackend(t, conn).(*pgproto3.ErrorResponse)
	if !isError || message.Code != "28000" {
		t.Fatalf("got %#v, want FATAL 28000", message)
	}
}

func TestProtocolNegotiation(t *testing.T) {
	cases := []struct {
		name             string
		minor            uint16
		parameters       []string
		wantUnrecognized []string
	}{
		{"3.2", 2, []string{"user", "app"}, nil},
		{"3.1 with _pq_ options", 1, []string{"user", "app", "_pq_.compression", "on"}, []string{"_pq_.compression"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fixture := startFrontend(t)
			tlsConn := fixture.upgrade(t, fixture.dial(t))
			if _, err := tlsConn.Write(startupBytes(testCase.minor, testCase.parameters...)); err != nil {
				t.Fatal(err)
			}
			negotiation, ok := readBackend(t, tlsConn).(*pgproto3.NegotiateProtocolVersion)
			if !ok || negotiation.NewestMinorProtocol != 0 || !slices.Equal(negotiation.UnrecognizedOptions, testCase.wantUnrecognized) {
				t.Fatalf("negotiation = %#v", negotiation)
			}
			startup := fixture.readServed(t, tlsConn)
			if startup.ProtocolMinor != testCase.minor {
				t.Errorf("minor = %d", startup.ProtocolMinor)
			}
			for _, parameter := range startup.Parameters {
				if parameter.Name == "_pq_.compression" {
					t.Errorf("_pq_ option forwarded")
				}
			}
		})
	}
}

func cancelBytes(processID uint32, secret []byte) []byte {
	message := binary.BigEndian.AppendUint32(nil, uint32(12+len(secret)))
	message = binary.BigEndian.AppendUint32(message, cancelRequestCode)
	message = binary.BigEndian.AppendUint32(message, processID)
	return append(message, secret...)
}

func TestCancelReachesPrimaryWithItsSecret(t *testing.T) {
	for _, overTLS := range []bool{false, true} {
		fixture := startFrontend(t)
		primarySecret := []byte{9, 8, 7, 6}
		proxySecret, err := fixture.cancels.Issue(4242, primarySecret)
		if err != nil {
			t.Fatal(err)
		}
		var conn io.ReadWriter = fixture.dial(t)
		if overTLS {
			conn = fixture.upgrade(t, conn.(net.Conn))
		}
		if _, err := conn.Write(cancelBytes(4242, proxySecret)); err != nil {
			t.Fatal(err)
		}
		select {
		case request := <-fixture.cancelRequests:
			want := cancelBytes(4242, primarySecret)
			if !bytes.Equal(request, want) {
				t.Fatalf("primary got %x, want %x", request, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("cancel didn't reach the primary (TLS %v)", overTLS)
		}
	}
}

// libpq 17 sends cancels over TLS and, with OpenSSL 3, reports the cancel
// as failed ("unexpected eof while reading") unless the server ends the TLS
// session with close_notify, as Postgres does. Go's client accepts a bare
// TCP close too, so the test reads the records under TLS 1.2, where an
// alert's record type is visible, and requires the last one to be an alert.
func TestCancelOverTLSEndsWithCloseNotify(t *testing.T) {
	fixture := startFrontend(t)
	proxySecret, err := fixture.cancels.Issue(4242, []byte{9, 8, 7, 6})
	if err != nil {
		t.Fatal(err)
	}
	recorder := &recordingConn{Conn: fixture.dial(t)}
	if _, err := recorder.Write(untyped(8, sslRequestCode)); err != nil {
		t.Fatal(err)
	}
	if answer := make([]byte, 1); func() error { _, err := io.ReadFull(recorder, answer); return err }() != nil || answer[0] != 'S' {
		t.Fatalf("SSLRequest answer %q", answer)
	}
	recorder.received = nil
	config := fixture.clientTLS.Clone()
	config.MaxVersion = tls.VersionTLS12
	tlsConn := tls.Client(recorder, config)
	if err := tlsConn.HandshakeContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := tlsConn.Write(cancelBytes(4242, proxySecret)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(tlsConn); err != nil {
		t.Fatalf("reading to the end: %v", err)
	}
	const alertRecord = 21
	if types := tlsRecordTypes(recorder.received); len(types) == 0 || types[len(types)-1] != alertRecord {
		t.Fatalf("record types from the proxy %v; want the last to be an alert (close_notify)", types)
	}
}

// recordingConn keeps every byte it reads.
type recordingConn struct {
	net.Conn
	received []byte
}

func (c *recordingConn) Read(target []byte) (int, error) {
	count, err := c.Conn.Read(target)
	c.received = append(c.received, target[:count]...)
	return count, err
}

// tlsRecordTypes lists the content type of each whole TLS record in stream.
func tlsRecordTypes(stream []byte) []byte {
	var types []byte
	for len(stream) >= 5 {
		length := int(binary.BigEndian.Uint16(stream[3:5]))
		if len(stream) < 5+length {
			break
		}
		types = append(types, stream[0])
		stream = stream[5+length:]
	}
	return types
}

func TestCancelWithUnknownKeyIsDropped(t *testing.T) {
	fixture := startFrontend(t)
	if _, err := fixture.cancels.Issue(4242, []byte{1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
	conn := fixture.dial(t)
	if _, err := conn.Write(cancelBytes(4242, []byte{0, 0, 0, 0})); err != nil {
		t.Fatal(err)
	}
	expectClosed(t, conn)
	select {
	case request := <-fixture.cancelRequests:
		t.Fatalf("an unknown key reached the primary: %x", request)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestCancelKeyRemove(t *testing.T) {
	keys := NewCancelKeys(PrimaryDialer{})
	secret, err := keys.Issue(1, []byte{1, 2, 3, 4})
	if err != nil || len(secret) != 4 || keys.Len() != 1 {
		t.Fatalf("Issue: %v, %d keys", err, keys.Len())
	}
	keys.Remove(1, secret)
	if keys.Len() != 0 {
		t.Fatalf("Remove left %d keys", keys.Len())
	}
}

func TestParseOptions(t *testing.T) {
	cases := []struct {
		text string
		want []model.Setting
	}{
		{"-c search_path=a,b", []model.Setting{{Name: "search_path", Value: "a,b"}}},
		{"-csearch_path=a", []model.Setting{{Name: "search_path", Value: "a"}}},
		{"--statement-timeout=5s", []model.Setting{{Name: "statement_timeout", Value: "5s"}}},
		{`-c application_name=has\ space`, []model.Setting{{Name: "application_name", Value: "has space"}}},
		{"-B 100", []model.Setting{{Value: "-B"}, {Value: "100"}}},
		{"-c", []model.Setting{{Value: "-c"}}},
		{"  ", []model.Setting{}},
	}
	for _, testCase := range cases {
		if got := parseOptions(testCase.text); !slices.Equal(got, testCase.want) {
			t.Errorf("parseOptions(%q) = %v, want %v", testCase.text, got, testCase.want)
		}
	}
}

func TestParseStartupLayout(t *testing.T) {
	body := startupBytes(0, "user", "app")[4:]
	if _, refusal := parseStartup(body[:len(body)-1]); refusal == nil {
		t.Errorf("a startup message without its final zero was accepted")
	}
	version2 := binary.BigEndian.AppendUint32(nil, 2<<16)
	if _, refusal := parseStartup(append(version2, 0)); refusal == nil || refusal.Code != "0A000" {
		t.Errorf("protocol 2 accepted: %v", refusal)
	}
}

func TestPrimaryDialerRefusedTLS(t *testing.T) {
	primary, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = primary.Close() }()
	go func() {
		conn, err := primary.Accept()
		if err != nil {
			return
		}
		_, _ = io.ReadFull(conn, make([]byte, 8))
		_, _ = conn.Write([]byte{'N'})
		_ = conn.Close()
	}()
	dialer := PrimaryDialer{Address: primary.Addr().String(), TLS: &tls.Config{MinVersion: tls.VersionTLS12}}
	if _, err := dialer.Dial(t.Context()); !errors.Is(err, ErrPrimaryRefusedTLS) {
		t.Fatalf("got %v, want ErrPrimaryRefusedTLS", err)
	}
}
