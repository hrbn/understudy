package frontend

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"
)

// alpnProtocol is the ALPN name Postgres 17 registered for direct TLS.
const alpnProtocol = "postgresql"

// sslRequestCode and the other codes are the startup message codes from the
// protocol documentation.
const (
	sslRequestCode    = 80877103
	gssencRequestCode = 80877104
	cancelRequestCode = 80877102
)

// ServerTLSConfig loads the certificate and key the listener presents to
// clients. The design presents the primary's own certificate, so
// tls-server-end-point channel binding hashes the same certificate on both
// legs and SCRAM-SHA-256-PLUS passes through unchanged.
func ServerTLSConfig(certFile, keyFile string) (*tls.Config, error) {
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("frontend: load listener certificate: %w", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{certificate},
		MinVersion:   tls.VersionTLS12,
		NextProtos:   []string{alpnProtocol},
	}, nil
}

// UpstreamTLSConfig verifies the primary against caFile (the system roots
// when empty) and serverName.
func UpstreamTLSConfig(caFile, serverName string) (*tls.Config, error) {
	config := &tls.Config{ServerName: serverName, MinVersion: tls.VersionTLS12}
	if caFile == "" {
		return config, nil
	}
	pem, err := os.ReadFile(caFile) //nolint:gosec // the path comes from the operator's config
	if err != nil {
		return nil, fmt.Errorf("frontend: read primary CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("frontend: no certificates in %s", caFile)
	}
	config.RootCAs = roots
	return config, nil
}

// PrimaryDialer opens connections to the primary for sessions and cancel
// requests. A nil TLS config connects in plain text, which only tests use.
type PrimaryDialer struct {
	Address string
	TLS     *tls.Config
	Timeout time.Duration
}

// ErrPrimaryRefusedTLS means the primary answered SSLRequest with 'N'.
var ErrPrimaryRefusedTLS = errors.New("frontend: primary refused TLS")

// Dial connects to the primary, negotiates TLS with SSLRequest, and returns
// the connection ready for a startup message.
func (d PrimaryDialer) Dial(ctx context.Context) (net.Conn, error) {
	timeout := d.Timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	dialer := net.Dialer{}
	conn, err := dialer.DialContext(ctx, "tcp", d.Address)
	if err != nil {
		return nil, fmt.Errorf("frontend: dial primary: %w", err)
	}
	if d.TLS == nil {
		return conn, nil
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	request := make([]byte, 8)
	binary.BigEndian.PutUint32(request[0:4], 8)
	binary.BigEndian.PutUint32(request[4:8], sslRequestCode)
	answer := make([]byte, 1)
	if _, err := conn.Write(request); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("frontend: send SSLRequest: %w", err)
	}
	if _, err := io.ReadFull(conn, answer); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("frontend: read SSLRequest answer: %w", err)
	}
	if answer[0] != 'S' {
		_ = conn.Close()
		return nil, ErrPrimaryRefusedTLS
	}
	tlsConn := tls.Client(conn, d.TLS)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("frontend: TLS handshake with primary: %w", err)
	}
	_ = conn.SetDeadline(time.Time{})
	return tlsConn, nil
}
