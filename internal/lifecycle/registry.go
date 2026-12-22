// Package lifecycle runs the proxy from preflight to exit: it starts the
// listeners, waits for a stop condition, drains the sessions, stops the
// components in order and returns the exit code.
package lifecycle

import (
	"sync"
	"time"

	"github.com/hrbn/understudy/internal/model"
)

// Registry tracks live sessions so drain can reach them. It implements
// model.SessionRegistry.
type Registry struct {
	mu            sync.Mutex
	sessionsByID  map[uint64]model.Drainer
	isDraining    bool
	drainDeadline time.Time
	// emptied is closed and replaced each time the last session leaves.
	emptied chan struct{}
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{sessionsByID: make(map[uint64]model.Drainer), emptied: make(chan struct{})}
}

// Add registers a session. A session that registers after drain started,
// because its startup was in progress when the listener closed, is drained
// at once with the same deadline.
func (r *Registry) Add(id uint64, session model.Drainer) {
	r.mu.Lock()
	r.sessionsByID[id] = session
	isDraining, deadline := r.isDraining, r.drainDeadline
	r.mu.Unlock()
	if isDraining {
		session.Drain(deadline)
	}
}

// Remove unregisters a session.
func (r *Registry) Remove(id uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, isPresent := r.sessionsByID[id]; !isPresent {
		return
	}
	delete(r.sessionsByID, id)
	if len(r.sessionsByID) == 0 {
		close(r.emptied)
		r.emptied = make(chan struct{})
	}
}

// Len returns the number of live sessions.
func (r *Registry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.sessionsByID)
}

// DrainAll marks the registry draining and asks every live session to close
// at its next idle point, or at deadline regardless. Drain calls happen
// outside the lock, because a session may call Remove from inside Drain.
func (r *Registry) DrainAll(deadline time.Time) {
	r.mu.Lock()
	r.isDraining, r.drainDeadline = true, deadline
	sessions := make([]model.Drainer, 0, len(r.sessionsByID))
	for _, session := range r.sessionsByID {
		sessions = append(sessions, session)
	}
	r.mu.Unlock()
	for _, session := range sessions {
		session.Drain(deadline)
	}
}

// emptiedOrNow returns a channel that is closed when no session is live: an
// already closed channel if none is live now.
func (r *Registry) emptiedOrNow() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.sessionsByID) == 0 {
		closed := make(chan struct{})
		close(closed)
		return closed
	}
	return r.emptied
}
