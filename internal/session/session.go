// Package session relays one client connection to the primary and observes
// it: the pending-request queue, prepared statements and portals,
// transaction units, reported settings and result digests. It never waits on
// anything outside the session.
package session

import (
	"bufio"
	"context"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hrbn/understudy/internal/frontend"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/telemetry"
	"github.com/hrbn/understudy/internal/wire"
)

const (
	writeBufferSize = 32 << 10
	// terminateGrace is how long a drained session waits for the primary
	// to close after Terminate before closing both sides itself.
	terminateGrace = 5 * time.Second
)

// fallbackMetrics serves a Server built without Metrics, as tests do. One
// registry for the process keeps sessions from each allocating their own.
var fallbackMetrics = sync.OnceValue(telemetry.NewMetrics)

// Server creates a session for each connection the frontend hands over. It
// implements frontend.SessionHandler.
type Server struct {
	Dialer      frontend.PrimaryDialer
	Cancels     *frontend.CancelKeys
	Records     model.RecordSink
	Outcomes    model.OutcomeSink
	PrimaryTime model.PrimaryTimeObserver
	Registry    model.SessionRegistry
	Metrics     *telemetry.Metrics
	Logger      *slog.Logger

	MaxDecoded             int
	MaxRecordBytes         int
	CanonicalMaxValueBytes int
	// FinalContext bounds the wait to deliver end-of-session records; drain
	// cancels it when it stops the classifier.
	FinalContext context.Context

	nextID atomic.Uint64
}

// forwardDelay holds the histogram children for one session, looked up once.
type forwardDelay struct {
	toPrimary prometheus.Observer
	toClient  prometheus.Observer
}

// Session is one client connection and its primary connection.
type Session struct {
	id      uint64
	server  *Server
	logger  *slog.Logger
	startup model.StartupInfo

	clientConn    net.Conn
	clientReader  *wire.Reader
	clientWriter  *bufio.Writer
	primaryConn   net.Conn
	primaryReader *wire.Reader
	primaryWriter *bufio.Writer

	observer     *observer
	forwardDelay forwardDelay

	drainRequested chan struct{}
	drainOnce      sync.Once
	drainExpired   chan struct{}
	expireOnce     sync.Once
	closeOnce      sync.Once

	cancelProcessID uint32
	cancelSecret    []byte
}

// Serve runs a session until either side closes. It owns conn.
func (s *Server) Serve(conn net.Conn, client *wire.Reader, startup model.StartupInfo) {
	session := &Session{
		id:             s.nextID.Add(1),
		server:         s,
		startup:        startup,
		clientConn:     conn,
		clientReader:   client,
		clientWriter:   bufio.NewWriterSize(conn, writeBufferSize),
		drainRequested: make(chan struct{}),
		drainExpired:   make(chan struct{}),
	}
	session.logger = s.logger().With("session_id", session.id)
	session.run()
}

// ID returns the session's ID, unique within the process.
func (s *Session) ID() uint64 { return s.id }

// Drain asks the session to close at its next idle point, and to close
// regardless at deadline. It never writes to a connection: it closes the
// drain channel and sets a read deadline of now on the client connection,
// which wakes the client-to-primary loop if it's blocked reading.
func (s *Session) Drain(deadline time.Time) {
	s.drainOnce.Do(func() {
		close(s.drainRequested)
		_ = s.clientConn.SetReadDeadline(time.Now())
		time.AfterFunc(time.Until(deadline), func() {
			s.expireOnce.Do(func() { close(s.drainExpired) })
			_ = s.clientConn.SetReadDeadline(time.Now())
		})
	})
}

func (s *Server) logger() *slog.Logger {
	if s.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return s.Logger
}

func (s *Session) run() {
	defer s.closeBoth()
	if s.server.Registry != nil {
		s.server.Registry.Add(s.id, s)
		defer s.server.Registry.Remove(s.id)
	}
	metrics := s.server.Metrics
	if metrics == nil {
		metrics = fallbackMetrics()
	}
	metrics.Sessions.Inc()
	defer metrics.Sessions.Dec()
	s.forwardDelay = forwardDelay{
		toPrimary: metrics.ForwardDelay.WithLabelValues("to_primary"),
		toClient:  metrics.ForwardDelay.WithLabelValues("to_client"),
	}

	primaryConn, err := s.server.Dialer.Dial(context.Background())
	if err != nil {
		s.logger.Warn("can't connect to the primary", "error", err)
		_, _ = s.clientConn.Write(frontend.EncodeFatal("08001", "the proxy can't connect to the primary"))
		return
	}
	s.primaryConn = primaryConn
	startupMessage, err := frontend.EncodeStartup(s.startup)
	if err != nil {
		s.logger.Warn("can't encode the startup message", "error", err)
		return
	}
	if _, err := primaryConn.Write(startupMessage); err != nil {
		s.logger.Warn("can't send the startup message", "error", err)
		return
	}

	s.primaryWriter = bufio.NewWriterSize(primaryConn, writeBufferSize)
	s.primaryReader = wire.NewReader(primaryConn, nil, s.server.MaxDecoded)
	// Each loop flushes the writer it owns before it waits for more input,
	// so writes are batched while input is buffered.
	s.clientReader.SetBeforeRead(s.primaryWriter.Flush)
	s.primaryReader.SetBeforeRead(s.clientWriter.Flush)

	startup := s.startup
	s.observer = newObserver(s.logger, recordEmitter{
		sessionID:      s.id,
		startup:        &startup,
		maxRecordBytes: s.server.MaxRecordBytes,
		records:        s.server.Records,
		outcomes:       s.server.Outcomes,
		primaryTime:    s.server.PrimaryTime,
	}, s.server.CanonicalMaxValueBytes)

	primaryDone := make(chan error, 1)
	go func() {
		err := s.relayPrimaryToClient()
		s.closeBoth()
		primaryDone <- err
	}()
	isDrained, clientErr := s.relayClientToPrimary()
	var primaryErr error
	if isDrained {
		// The primary closes after Terminate; give it a moment.
		select {
		case primaryErr = <-primaryDone:
		case <-time.After(terminateGrace):
			s.closeBoth()
			primaryErr = <-primaryDone
		}
	} else {
		s.closeBoth()
		primaryErr = <-primaryDone
	}
	s.logger.Debug("session ended", "client_error", clientErr, "primary_error", primaryErr, "drained", isDrained)
	s.finish()
}

// finish runs after both loops have ended.
func (s *Session) finish() {
	if s.cancelSecret != nil {
		s.server.Cancels.Remove(s.cancelProcessID, s.cancelSecret)
	}
	ctx := s.server.FinalContext
	if ctx == nil {
		ctx = context.Background()
	}
	s.observer.flushDeferred(false)
	s.server.Records.SendFinal(ctx, s.observer.emitter.sessionEnd())
	s.observer.release()
}

func (s *Session) closeBoth() {
	s.closeOnce.Do(func() {
		_ = s.clientConn.Close()
		if s.primaryConn != nil {
			_ = s.primaryConn.Close()
		}
	})
}
