// Package testutil holds test helpers: a manual clock and fakes for the
// interfaces that cross package lines. Only tests import it.
package testutil

import (
	"sync"
	"time"

	"github.com/hrbn/understudy/internal/model"
)

// ManualClock is a model.Clock that moves only when Advance is called.
type ManualClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*manualTimer
}

// NewManualClock returns a clock set to start.
func NewManualClock(start time.Time) *ManualClock {
	return &ManualClock{now: start}
}

// Now returns the clock's current time, which moves only on Advance.
func (c *ManualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimer returns a timer that fires when Advance moves the clock past its
// deadline.
func (c *ManualClock) NewTimer(d time.Duration) model.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	timer := &manualTimer{clock: c, channel: make(chan time.Time, 1), deadline: c.now.Add(d), isActive: true}
	c.timers = append(c.timers, timer)
	if d <= 0 {
		timer.fireLocked(c.now)
	}
	return timer
}

// Advance moves the clock forward and fires every timer that is due.
func (c *ManualClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for _, timer := range c.timers {
		if timer.isActive && !timer.deadline.After(c.now) {
			timer.fireLocked(c.now)
		}
	}
}

// ActiveTimers returns how many timers are waiting to fire, so a test can
// wait until the code under test has armed one.
func (c *ManualClock) ActiveTimers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	active := 0
	for _, timer := range c.timers {
		if timer.isActive {
			active++
		}
	}
	return active
}

type manualTimer struct {
	clock    *ManualClock
	channel  chan time.Time
	deadline time.Time
	isActive bool
}

func (t *manualTimer) fireLocked(now time.Time) {
	t.isActive = false
	select {
	case t.channel <- now:
	default:
	}
}

func (t *manualTimer) C() <-chan time.Time { return t.channel }

func (t *manualTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	wasActive := t.isActive
	t.isActive = false
	return wasActive
}

func (t *manualTimer) Reset(d time.Duration) bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	wasActive := t.isActive
	t.deadline = t.clock.now.Add(d)
	t.isActive = true
	if d <= 0 {
		t.fireLocked(t.clock.now)
	}
	return wasActive
}
