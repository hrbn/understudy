package session

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/frontend"
	"github.com/hrbn/understudy/internal/wire"
)

// terminateMessage is the protocol's Terminate.
var terminateMessage = []byte{'X', 0, 0, 0, 4}

// relayClientToPrimary reads client messages, observes them and forwards
// their original bytes. It's the only writer to the primary. It returns
// isDrained when it ended the session for a drain, in which case the
// primary-to-client loop finishes the close.
func (s *Session) relayClientToPrimary() (isDrained bool, err error) {
	for {
		if isForced, shouldClose := s.drainDecision(); shouldClose {
			s.terminatePrimary(isForced)
			return true, nil
		}
		message, err := s.clientReader.Next()
		if errors.Is(err, wire.ErrWoken) {
			// A drain request or an idle session woke the loop. Clear the
			// deadline first, so a wake-up set after this point isn't lost,
			// then check again at the top.
			_ = s.clientConn.SetReadDeadline(time.Time{})
			continue
		}
		if err != nil {
			return false, err
		}
		if isForced, shouldClose := s.drainDecision(); shouldClose {
			// The message arrived after the decision to close; it isn't
			// forwarded, and it never ran.
			s.terminatePrimary(isForced)
			return true, nil
		}
		started := time.Now()
		if message.IsLarge {
			s.observer.observeFrontend(message)
			if _, err := s.primaryWriter.Write(message.Raw); err != nil {
				return false, err
			}
			if err := s.clientReader.CopyRest(s.primaryWriter); err != nil {
				return false, err
			}
		} else {
			s.observer.observeFrontend(message)
			if _, err := s.primaryWriter.Write(message.Raw); err != nil {
				return false, err
			}
		}
		s.forwardDelay.toPrimary.Observe(time.Since(started).Seconds())
		if message.Type == 'X' {
			return false, s.primaryWriter.Flush()
		}
	}
}

// relayPrimaryToClient reads primary messages, forwards their original bytes
// and then observes them. It's the only writer to the client.
func (s *Session) relayPrimaryToClient() error {
	for {
		message, err := s.primaryReader.Next()
		if err != nil {
			if s.isDraining() {
				_, _ = s.clientWriter.Write(frontend.EncodeFatal("57P01", "terminating connection because the proxy is shutting down"))
			}
			_ = s.clientWriter.Flush()
			return err
		}
		started := time.Now()
		raw := message.Raw
		if message.Type == 'K' && !message.IsLarge {
			raw, err = s.replaceCancelKey(message.Body())
			if err != nil {
				return err
			}
		}
		if _, err := s.clientWriter.Write(raw); err != nil {
			return err
		}
		if message.IsLarge {
			if err := s.primaryReader.CopyRest(s.clientWriter); err != nil {
				return err
			}
		}
		s.observer.observeBackend(message)
		s.forwardDelay.toClient.Observe(time.Since(started).Seconds())
		if message.Type == 'Z' && s.isDraining() && s.observer.isIdle() {
			// Wake the client-to-primary loop so it sees the idle state.
			_ = s.clientConn.SetReadDeadline(time.Now())
		}
	}
}

// replaceCancelKey keeps the primary's process ID and gives the client a
// proxy-issued secret, so a cancel has to go through the proxy's map.
func (s *Session) replaceCancelKey(body []byte) ([]byte, error) {
	var keyData pgproto3.BackendKeyData
	if err := keyData.Decode(body); err != nil {
		return nil, err
	}
	proxySecret, err := s.server.Cancels.Issue(keyData.ProcessID, keyData.SecretKey)
	if err != nil {
		return nil, err
	}
	s.cancelProcessID, s.cancelSecret = keyData.ProcessID, proxySecret
	return (&pgproto3.BackendKeyData{ProcessID: keyData.ProcessID, SecretKey: proxySecret}).Encode(nil)
}

// drainDecision reports whether the session should close now: the drain
// deadline passed (forced), or a drain was requested and the session is
// idle.
func (s *Session) drainDecision() (isForced, shouldClose bool) {
	select {
	case <-s.drainExpired:
		return true, true
	default:
	}
	if s.isDraining() && s.observer.isIdle() {
		return false, true
	}
	return false, false
}

func (s *Session) isDraining() bool {
	select {
	case <-s.drainRequested:
		return true
	default:
		return false
	}
}

// terminatePrimary sends Terminate. The primary closes its side, and the
// primary-to-client loop sends the client 57P01 when it reads the EOF. At
// the drain deadline the session may be mid-transaction, and the primary
// reads Terminate only after its current statement, so the connection is
// closed as well; the primary rolls the transaction back.
func (s *Session) terminatePrimary(isForced bool) {
	_, _ = s.primaryWriter.Write(terminateMessage)
	_ = s.primaryWriter.Flush()
	if isForced {
		_ = s.primaryConn.Close()
	}
}
