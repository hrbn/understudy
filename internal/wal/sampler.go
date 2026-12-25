// Package wal stamps shadow jobs with primary WAL positions and reports how
// far the shadow has applied.
package wal

import (
	"context"
	"sync"
	"time"

	"github.com/hrbn/understudy/internal/model"
)

// InsertPositionReader reads pg_current_wal_insert_lsn() on the primary.
type InsertPositionReader interface {
	CurrentInsertLSN(ctx context.Context) (model.LSN, error)
}

// Sample is one reading of the primary's WAL insert position.
type Sample struct {
	Started time.Time
	LSN     model.LSN
}

// SamplerConfig holds the sampler's settings.
type SamplerConfig struct {
	// Interval is the shortest time between two samples taken on demand
	// (wal.sample_interval), so the sampler queries the primary at most
	// once per Interval while jobs wait, and about once per job when jobs
	// arrive more slowly.
	Interval time.Duration
	// IdleInterval is the time between samples when nobody is waiting
	// (wal.idle_sample_interval), so lag stays current.
	IdleInterval time.Duration
	// History is how many samples to keep for lag in seconds.
	History int
}

// Sampler hands out WAL stamps. A stamp is the insert position from a sample
// that started after a job's primary response completed, so it covers every
// commit the response could have seen.
type Sampler struct {
	reader  InsertPositionReader
	clock   model.Clock
	charger model.Charger
	config  SamplerConfig

	wake chan struct{}

	mu           sync.Mutex
	waiters      []stampWaiter
	samples      []Sample
	onIdleSample func()
}

type stampWaiter struct {
	after time.Time
	reply chan stampReply
}

type stampReply struct {
	lsn model.LSN
	err error
}

// NewSampler returns a Sampler. Run must be called for it to take samples.
func NewSampler(reader InsertPositionReader, clock model.Clock, charger model.Charger, config SamplerConfig) *Sampler {
	if config.History <= 0 {
		config.History = 1024
	}
	sampler := &Sampler{
		reader:  reader,
		clock:   clock,
		charger: charger,
		config:  config,
		wake:    make(chan struct{}, 1),
	}
	return sampler
}

// OnIdleSample sets a function called after each sample taken while nobody
// was waiting. The gate uses it to poll the progress source, so the lag
// gauges stay current.
func (s *Sampler) OnIdleSample(callback func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onIdleSample = callback
}

// Stamp returns the LSN of a sample that started after the given time. It
// blocks until such a sample exists or ctx ends.
func (s *Sampler) Stamp(ctx context.Context, after time.Time) (model.LSN, error) {
	s.mu.Lock()
	if newest, ok := s.newestLocked(); ok && newest.Started.After(after) {
		s.mu.Unlock()
		return newest.LSN, nil
	}
	reply := make(chan stampReply, 1)
	s.waiters = append(s.waiters, stampWaiter{after: after, reply: reply})
	s.mu.Unlock()

	select {
	case s.wake <- struct{}{}:
	default:
	}
	select {
	case answer := <-reply:
		return answer.lsn, answer.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// Run takes samples until ctx ends: on demand, at most once per Interval,
// and once per IdleInterval when nobody is waiting.
func (s *Sampler) Run(ctx context.Context) {
	idle := s.clock.NewTimer(s.config.IdleInterval)
	defer idle.Stop()
	var lastStarted time.Time
	for {
		if !s.hasWaiters() {
			select {
			case <-ctx.Done():
				return
			case <-s.wake:
				continue
			case <-idle.C():
				lastStarted = s.sample(ctx, true)
				idle.Reset(s.config.IdleInterval)
				continue
			}
		}
		if wait := lastStarted.Add(s.config.Interval).Sub(s.clock.Now()); wait > 0 {
			pause := s.clock.NewTimer(wait)
			select {
			case <-ctx.Done():
				pause.Stop()
				return
			case <-pause.C():
			}
		}
		lastStarted = s.sample(ctx, false)
		idle.Reset(s.config.IdleInterval)
	}
}

func (s *Sampler) hasWaiters() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.waiters) > 0
}

// sample reads the insert position once and answers every waiter whose time
// is before the sample's start. A failed read answers them with the error.
func (s *Sampler) sample(ctx context.Context, isIdle bool) time.Time {
	started := s.clock.Now()
	lsn, err := s.reader.CurrentInsertLSN(ctx)
	cost := s.clock.Now().Sub(started)
	if s.charger != nil {
		s.charger.Charge("sampler", cost)
	}

	s.mu.Lock()
	if err == nil {
		s.samples = append(s.samples, Sample{Started: started, LSN: lsn})
		if excess := len(s.samples) - s.config.History; excess > 0 {
			s.samples = append(s.samples[:0], s.samples[excess:]...)
		}
	}
	waiting := s.waiters[:0]
	for _, waiter := range s.waiters {
		if started.After(waiter.after) {
			waiter.reply <- stampReply{lsn: lsn, err: err}
		} else {
			waiting = append(waiting, waiter)
		}
	}
	clear(s.waiters[len(waiting):])
	s.waiters = waiting
	callback := s.onIdleSample
	s.mu.Unlock()

	if isIdle && err == nil && callback != nil {
		callback()
	}
	return started
}

// Newest returns the most recent sample.
func (s *Sampler) Newest() (Sample, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.newestLocked()
}

func (s *Sampler) newestLocked() (Sample, bool) {
	if len(s.samples) == 0 {
		return Sample{}, false
	}
	return s.samples[len(s.samples)-1], true
}

// Lag returns how far the shadow's applied position is behind the newest
// sample, in bytes, and how long ago the primary wrote the oldest WAL the
// shadow hasn't applied: the age of the earliest kept sample past the applied
// position. Both are 0 when the shadow has applied the newest sample.
func (s *Sampler) Lag(applied model.LSN) (bytes uint64, seconds float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	newest, ok := s.newestLocked()
	if !ok || applied >= newest.LSN {
		return 0, 0
	}
	bytes = newest.LSN.BytesAfter(applied)
	for _, sample := range s.samples {
		if sample.LSN > applied {
			return bytes, s.clock.Now().Sub(sample.Started).Seconds()
		}
	}
	return bytes, 0
}
