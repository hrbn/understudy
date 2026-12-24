package testutil

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/hrbn/understudy/internal/model"
)

// ErrScriptExhausted is returned when a scripted fake runs out of replies.
var ErrScriptExhausted = errors.New("testutil: no scripted reply left")

// Reply is one scripted query result.
type Reply struct {
	Result model.Result
	Err    error
}

// ScriptedPrimary is a fake recheck.PrimaryQuerier that returns its replies
// in order and records the timeouts it was given.
type ScriptedPrimary struct {
	mu       sync.Mutex
	Replies  []Reply
	Timeouts []time.Duration
}

// Query returns the next scripted reply and records the timeout it was given.
func (p *ScriptedPrimary) Query(_ context.Context, _ model.Query, timeout time.Duration) (model.Result, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Timeouts = append(p.Timeouts, timeout)
	return popReply(&p.Replies)
}

// ScriptedShadow is a fake recheck.ShadowQuerier that returns its replies in
// order and records the stamps it was asked to wait for.
type ScriptedShadow struct {
	mu      sync.Mutex
	Replies []Reply
	Stamps  []model.LSN
}

// Query returns the next scripted reply and records the stamp it was given.
func (s *ScriptedShadow) Query(_ context.Context, _ model.Query, stamp model.LSN) (model.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Stamps = append(s.Stamps, stamp)
	return popReply(&s.Replies)
}

func popReply(replies *[]Reply) (model.Result, error) {
	if len(*replies) == 0 {
		return model.Result{}, ErrScriptExhausted
	}
	next := (*replies)[0]
	*replies = (*replies)[1:]
	return next.Result, next.Err
}

// CountingStamper is a fake Stamper that returns 100, 200, 300 and so on, and
// records the times it was given.
type CountingStamper struct {
	mu     sync.Mutex
	After  []time.Time
	Err    error
	issued model.LSN
}

// Stamp returns 100, 200, 300 and so on, and records each time it was asked for.
func (s *CountingStamper) Stamp(_ context.Context, after time.Time) (model.LSN, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.After = append(s.After, after)
	if s.Err != nil {
		return 0, s.Err
	}
	s.issued += 100
	return s.issued, nil
}

// RecordingBudget is a Budget that admits a fixed number of rounds (all of
// them when Rounds is negative) and records what it's charged. Reserve
// returns TimeoutFactor times the P0 duration, or MinTimeout when that's
// shorter.
type RecordingBudget struct {
	mu            sync.Mutex
	Rounds        int
	TimeoutFactor int
	MinTimeout    time.Duration
	Charged       []time.Duration
	// Overdrafts counts the rereads reserved with ReserveOverdraft.
	Overdrafts int
	acquired   int
}

// Reserve admits a read while Rounds is above zero, or always when it's -1,
// with TimeoutFactor times P0's duration as the timeout and MinTimeout as a
// floor.
func (b *RecordingBudget) Reserve(p0Duration time.Duration) (time.Duration, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.Rounds >= 0 && b.acquired >= b.Rounds {
		return 0, false
	}
	b.acquired++
	factor := b.TimeoutFactor
	if factor == 0 {
		factor = 4
	}
	return max(time.Duration(factor)*p0Duration, b.MinTimeout), true
}

// ReserveOverdraft always admits, with the timeout Reserve would give, and
// counts the overdraft. It doesn't use up Rounds.
func (b *RecordingBudget) ReserveOverdraft(p0Duration time.Duration) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.Overdrafts++
	factor := b.TimeoutFactor
	if factor == 0 {
		factor = 4
	}
	return max(time.Duration(factor)*p0Duration, b.MinTimeout)
}

// Settle records the primary time a read used.
func (b *RecordingBudget) Settle(_, actual time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.Charged = append(b.Charged, actual)
}

// FakeProgress is a fake wal.ProgressSource whose applied position the test
// sets.
type FakeProgress struct {
	mu      sync.Mutex
	applied model.LSN
	err     error
}

// Set changes the reported position and error.
func (p *FakeProgress) Set(applied model.LSN, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.applied, p.err = applied, err
}

// Applied returns the position and error last given to Set.
func (p *FakeProgress) Applied(context.Context) (model.LSN, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.applied, p.err
}
