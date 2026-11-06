package frontend

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// cancelKey is what a client presents in a CancelRequest: the primary's
// process ID and the secret the proxy issued.
type cancelKey struct {
	processID   uint32
	proxySecret string
}

// CancelKeys maps proxy-issued cancel secrets to the primary's. Sessions
// issue a key when the primary sends BackendKeyData and remove it when they
// end.
type CancelKeys struct {
	dialer PrimaryDialer

	mu                   sync.Mutex
	primarySecretByProxy map[cancelKey][]byte
}

// NewCancelKeys returns an empty map that sends cancels through dialer.
func NewCancelKeys(dialer PrimaryDialer) *CancelKeys {
	return &CancelKeys{dialer: dialer, primarySecretByProxy: map[cancelKey][]byte{}}
}

// Issue records the primary's secret for processID and returns a new random
// 4-byte secret for the client. Clients are told to speak protocol 3.0, so
// their secret is 4 bytes even when the primary's isn't.
func (k *CancelKeys) Issue(processID uint32, primarySecret []byte) ([]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for {
		proxySecret := make([]byte, 4)
		if _, err := rand.Read(proxySecret); err != nil {
			return nil, fmt.Errorf("frontend: cancel secret: %w", err)
		}
		key := cancelKey{processID: processID, proxySecret: string(proxySecret)}
		if _, exists := k.primarySecretByProxy[key]; exists {
			continue
		}
		k.primarySecretByProxy[key] = append([]byte(nil), primarySecret...)
		return proxySecret, nil
	}
}

// Remove forgets a key.
func (k *CancelKeys) Remove(processID uint32, proxySecret []byte) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.primarySecretByProxy, cancelKey{processID: processID, proxySecret: string(proxySecret)})
}

// Len returns the number of keys held.
func (k *CancelKeys) Len() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.primarySecretByProxy)
}

// Cancel sends the primary a CancelRequest for the mapped key. An unknown
// key is dropped without an error, as Postgres does, so the reply doesn't
// tell a client which keys exist.
func (k *CancelKeys) Cancel(ctx context.Context, processID uint32, proxySecret []byte) error {
	k.mu.Lock()
	primarySecret, exists := k.primarySecretByProxy[cancelKey{processID: processID, proxySecret: string(proxySecret)}]
	k.mu.Unlock()
	if !exists {
		return nil
	}
	conn, err := k.dialer.Dial(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	request, err := (&pgproto3.CancelRequest{ProcessID: processID, SecretKey: primarySecret}).Encode(nil)
	if err != nil {
		return fmt.Errorf("frontend: encode cancel: %w", err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write(request); err != nil {
		return fmt.Errorf("frontend: send cancel: %w", err)
	}
	// The primary closes the connection after reading the request. Waiting
	// for that keeps the request from being cut off by our own close.
	_, _ = conn.Read(make([]byte, 1))
	return nil
}

// parseCancelRequest splits a CancelRequest body (after the length) into the
// process ID and the secret. Protocol 3.2 secrets can be up to 256 bytes.
func parseCancelRequest(body []byte) (uint32, []byte, bool) {
	if len(body) < 8 || len(body) > 8+256 || binary.BigEndian.Uint32(body[:4]) != cancelRequestCode {
		return 0, nil, false
	}
	return binary.BigEndian.Uint32(body[4:8]), body[8:], true
}
