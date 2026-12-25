// Package frontend accepts client connections: it negotiates TLS, reads the
// startup message, answers cancel requests, and hands each connection to a
// SessionHandler.
package frontend

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/wire"
)

// SessionHandler runs a session on a connection whose TLS handshake and
// startup message are done. client is the framer that read the startup
// message, so no buffered byte is lost. Serve owns conn and closes it.
//
// The design lists this interface in model (item 13a); it's here because it
// takes a *wire.Reader, and model imports no other internal package.
type SessionHandler interface {
	Serve(conn net.Conn, client *wire.Reader, startup model.StartupInfo)
}

// Listener accepts client connections.
type Listener struct {
	TLS        *tls.Config
	Handler    SessionHandler
	Cancels    *CancelKeys
	MaxDecoded int
	Logger     *slog.Logger
	// StartupTimeout bounds the time from accept to a startup message, like
	// Postgres's authentication_timeout. Zero means 60 s.
	StartupTimeout time.Duration

	mu       sync.Mutex
	listener net.Listener
	isClosed bool
	starting sync.WaitGroup
}

// Serve accepts connections until Close. It returns nil after Close and the
// accept error otherwise.
func (l *Listener) Serve(listener net.Listener) error {
	l.mu.Lock()
	if l.isClosed {
		l.mu.Unlock()
		return listener.Close()
	}
	l.listener = listener
	l.mu.Unlock()
	for {
		conn, err := listener.Accept()
		if err != nil {
			l.mu.Lock()
			isClosed := l.isClosed
			l.mu.Unlock()
			if isClosed {
				return nil
			}
			return err
		}
		l.starting.Add(1)
		go l.handle(conn)
	}
}

// Close stops accepting connections. Connections still in startup finish
// it; WaitStarting waits for them.
func (l *Listener) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.isClosed = true
	if l.listener == nil {
		return nil
	}
	return l.listener.Close()
}

// WaitStarting waits until every accepted connection has either been handed
// to the handler or closed.
func (l *Listener) WaitStarting() { l.starting.Wait() }

func (l *Listener) logger() *slog.Logger {
	if l.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return l.Logger
}

func (l *Listener) handle(raw net.Conn) {
	isHandedOff := false
	defer func() {
		if recovered := recover(); recovered != nil {
			l.logger().Error("startup panic", "panic", recovered)
		}
		if !isHandedOff {
			l.starting.Done()
			_ = raw.Close()
		}
	}()
	timeout := l.StartupTimeout
	if timeout == 0 {
		timeout = 60 * time.Second
	}
	_ = raw.SetDeadline(time.Now().Add(timeout))
	conn, reader, startup, ok := l.negotiate(raw)
	if !ok {
		return
	}
	_ = conn.SetDeadline(time.Time{})
	isHandedOff = true
	l.starting.Done()
	l.Handler.Serve(conn, reader, startup)
}

// negotiate runs everything before the session: TLS, GSSENC refusal,
// cancel requests and the startup message. It returns ok only for a startup
// message the session should serve.
func (l *Listener) negotiate(raw net.Conn) (net.Conn, *wire.Reader, model.StartupInfo, bool) {
	first := make([]byte, 8)
	for {
		// Read exactly 8 bytes, unbuffered: nothing past an SSLRequest is
		// read in plain text (CVE-2021-23214).
		if _, err := io.ReadFull(raw, first); err != nil {
			return nil, nil, model.StartupInfo{}, false
		}
		if first[0] == 0x16 {
			return l.afterTLS(&replayConn{Conn: raw, prefix: append([]byte(nil), first...)}, true)
		}
		length := binary.BigEndian.Uint32(first[:4])
		code := binary.BigEndian.Uint32(first[4:8])
		switch {
		case length == 8 && code == sslRequestCode:
			if _, err := raw.Write([]byte{'S'}); err != nil {
				return nil, nil, model.StartupInfo{}, false
			}
			return l.afterTLS(raw, false)
		case length == 8 && code == gssencRequestCode:
			if _, err := raw.Write([]byte{'N'}); err != nil {
				return nil, nil, model.StartupInfo{}, false
			}
		case code == cancelRequestCode && length >= 16 && length <= 12+256:
			rest := make([]byte, length-8)
			if _, err := io.ReadFull(raw, rest); err != nil {
				return nil, nil, model.StartupInfo{}, false
			}
			l.cancel(append(first[4:8:8], rest...))
			return nil, nil, model.StartupInfo{}, false
		case length >= 8 && length <= wire.MaxStartupLength && code>>16 == 3:
			_, _ = raw.Write(EncodeFatal("28000", "the proxy accepts only TLS connections"))
			return nil, nil, model.StartupInfo{}, false
		default:
			return nil, nil, model.StartupInfo{}, false
		}
	}
}

func (l *Listener) afterTLS(handshakeSource net.Conn, isDirect bool) (net.Conn, *wire.Reader, model.StartupInfo, bool) {
	tlsConn := tls.Server(handshakeSource, l.TLS)
	// The startup deadline set on the connection bounds the handshake.
	if err := tlsConn.HandshakeContext(context.Background()); err != nil {
		l.logger().Debug("client TLS handshake failed", "error", err)
		return nil, nil, model.StartupInfo{}, false
	}
	if isDirect && tlsConn.ConnectionState().NegotiatedProtocol != alpnProtocol {
		// Postgres requires ALPN for direct TLS, so a client that can't
		// name the protocol isn't mistaken for one that can.
		return endTLS(tlsConn)
	}
	reader := wire.NewReader(tlsConn, tlsConn, l.MaxDecoded)
	message, err := reader.ReadStartup()
	if err != nil {
		return endTLS(tlsConn)
	}
	body := message.Body()
	code := binary.BigEndian.Uint32(body[:4])
	switch code {
	case cancelRequestCode:
		l.cancel(body)
		return endTLS(tlsConn)
	case sslRequestCode, gssencRequestCode:
		return endTLS(tlsConn)
	}
	request, refusal := parseStartup(body)
	if refusal != nil {
		_, _ = tlsConn.Write(EncodeFatal(refusal.Code, refusal.Message))
		return endTLS(tlsConn)
	}
	if request.needsNegotiation() {
		negotiation, err := encodeNegotiation(request.unrecognized)
		if err != nil {
			return endTLS(tlsConn)
		}
		if _, err := tlsConn.Write(negotiation); err != nil {
			return endTLS(tlsConn)
		}
	}
	request.info.IsDirectTLS = isDirect
	return tlsConn, reader, request.info, true
}

// endTLS ends a TLS connection that won't become a session with
// close_notify, as Postgres does. libpq 17 sends cancel requests over TLS,
// and with OpenSSL 3 it reports a cancel as failed when the server closes
// the connection without close_notify.
func endTLS(tlsConn *tls.Conn) (net.Conn, *wire.Reader, model.StartupInfo, bool) {
	_ = tlsConn.Close()
	return nil, nil, model.StartupInfo{}, false
}

func (l *Listener) cancel(body []byte) {
	processID, secret, ok := parseCancelRequest(body)
	if !ok || l.Cancels == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := l.Cancels.Cancel(ctx, processID, secret); err != nil {
		l.logger().Warn("cancel request failed", "error", err)
	}
}

// replayConn returns prefix before reading from the connection. Direct TLS
// starts with the 8 bytes the listener already read.
type replayConn struct {
	net.Conn
	prefix []byte
}

func (c *replayConn) Read(target []byte) (int, error) {
	if len(c.prefix) > 0 {
		count := copy(target, c.prefix)
		c.prefix = c.prefix[count:]
		return count, nil
	}
	return c.Conn.Read(target)
}
