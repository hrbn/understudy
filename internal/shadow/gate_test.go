package shadow

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/telemetry"
	testclock "github.com/hrbn/understudy/internal/testutil"
	"github.com/hrbn/understudy/internal/wal"
)

// scriptedStamper hands out increasing stamps and records each call's
// after time.
type scriptedStamper struct {
	mutex  sync.Mutex
	next   model.LSN
	afters []time.Time
	err    error
}

func (s *scriptedStamper) Stamp(_ context.Context, after time.Time) (model.LSN, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.afters = append(s.afters, after)
	if s.err != nil {
		return 0, s.err
	}
	s.next += 10
	return s.next, nil
}

func (s *scriptedStamper) calls() []time.Time {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return append([]time.Time(nil), s.afters...)
}

// settableProgress reports whatever the test sets.
type settableProgress struct {
	mutex   sync.Mutex
	applied model.LSN
	err     error
	polls   int
}

func (p *settableProgress) Applied(context.Context) (model.LSN, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.polls++
	return p.applied, p.err
}

func (p *settableProgress) set(applied model.LSN, err error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.applied, p.err = applied, err
}

func (p *settableProgress) pollCount() int {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return p.polls
}

// countingBreaker counts attempts, and records dropped trials.
type countingBreaker struct {
	mutex     sync.Mutex
	successes int
	failures  int
	dropped   []uint64
	finished  map[uint64]bool
}

func (b *countingBreaker) Attempt(isSuccess bool) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if isSuccess {
		b.successes++
	} else {
		b.failures++
	}
}

func (b *countingBreaker) ForceTrip(string) {}
func (b *countingBreaker) Release(string)   {}

func (b *countingBreaker) JobDropped(job model.Job) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.dropped = append(b.dropped, job.ID)
}

func (b *countingBreaker) JobFinished(job model.Job, isSuccess bool) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if b.finished == nil {
		b.finished = map[uint64]bool{}
	}
	b.finished[job.ID] = isSuccess
	if isSuccess {
		b.successes++
	} else {
		b.failures++
	}
}

func (b *countingBreaker) counts() (successes, failures int) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.successes, b.failures
}

type lagFromStamp struct{}

func (lagFromStamp) Lag(applied model.LSN) (uint64, float64) { return uint64(100 - applied), 0.5 }

type gateHarness struct {
	t        *testing.T
	gate     *Gate
	stamper  *scriptedStamper
	progress *settableProgress
	breaker  *countingBreaker
	outcomes *testclock.RecordingOutcomes
	metrics  *telemetry.Metrics
	next     uint64
}

var testGateConfig = GateConfig{
	MaxBytes: 64 << 20, MaxAge: 30 * time.Second, PollInterval: time.Millisecond,
	PollTimeout: time.Second, AgeCheckInterval: time.Millisecond,
}

func newGateHarness(t *testing.T, config GateConfig) *gateHarness {
	h := &gateHarness{
		t: t, stamper: &scriptedStamper{}, progress: &settableProgress{}, breaker: &countingBreaker{},
		outcomes: &testclock.RecordingOutcomes{}, metrics: telemetry.NewMetrics(),
	}
	h.gate = NewGate(config, h.stamper, h.progress, lagFromStamp{}, h.breaker, h.outcomes, nil,
		model.RealClock{}, slog.New(slog.DiscardHandler), h.metrics)
	h.gate.SetTrialTracker(h.breaker)
	return h
}

// start runs the gate's loops until the test ends.
func (h *gateHarness) start() *gateHarness {
	ctx, cancel := context.WithCancel(h.t.Context())
	done := make(chan struct{})
	go func() {
		h.gate.Run(ctx)
		close(done)
	}()
	h.t.Cleanup(func() {
		cancel()
		<-done
	})
	return h
}

func (h *gateHarness) job() model.Job {
	h.next++
	return model.Job{
		ID: h.next, Query: model.Query{SQL: "SELECT 1", Shape: "shape"}, Created: time.Now(),
		P0: model.Result{Completed: time.Now()},
	}
}

func (h *gateHarness) take(t *testing.T) model.Job {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	job, ok := h.gate.Next(ctx)
	if !ok {
		t.Fatal("no job became ready")
	}
	return job
}

func (h *gateHarness) waitingCount() int {
	h.gate.mutex.Lock()
	defer h.gate.mutex.Unlock()
	return len(h.gate.waiting)
}

func (h *gateHarness) reasons() []outcome.Reason {
	var reasons []outcome.Reason
	for _, counted := range h.outcomes.Outcomes() {
		reasons = append(reasons, counted.Reason)
	}
	return reasons
}

func TestGateReleasesInOrder(t *testing.T) {
	h := newGateHarness(t, testGateConfig).start()
	var added []model.Job
	for i := range 3 {
		job := h.job()
		h.gate.Add(job)
		added = append(added, job)
		waitFor(t, func() bool { return h.waitingCount() == i+1 })
	}
	h.progress.set(15, nil)
	if job := h.take(t); job.ID != added[0].ID || job.Stamp != 10 {
		t.Errorf("first ready job = %d at %d", job.ID, job.Stamp)
	}
	h.progress.set(30, nil)
	for _, want := range added[1:] {
		if job := h.take(t); job.ID != want.ID {
			t.Errorf("ready job = %d, want %d", job.ID, want.ID)
		}
	}
	if jobs, bytes := h.gate.Depth(); jobs != 0 || bytes != 0 {
		t.Errorf("depth after taking every job = %d jobs, %d bytes", jobs, bytes)
	}
	if successes, _ := h.breaker.counts(); successes == 0 {
		t.Error("successful polls weren't reported to the breaker")
	}
	if got := testutil.ToFloat64(h.metrics.ShadowLagBytes); got != 70 {
		t.Errorf("shadow_lag_bytes = %v, want 70", got)
	}
}

func TestGateStampsBatchWithLatestCompletion(t *testing.T) {
	h := newGateHarness(t, testGateConfig)
	latest := time.Now().Add(time.Hour)
	early, late := h.job(), h.job()
	late.P0.Completed = latest
	h.gate.Add(late)
	h.gate.Add(early)
	h.start()
	waitFor(t, func() bool { return h.waitingCount() == 2 })
	if calls := h.stamper.calls(); len(calls) != 1 || !calls[0].Equal(latest) {
		t.Errorf("stamp calls = %v, want one at the latest completion", calls)
	}
}

func TestGateByteBound(t *testing.T) {
	sample := model.Job{Query: model.Query{SQL: "SELECT 1", Shape: "shape"}}
	config := testGateConfig
	config.MaxBytes = int64(2 * sample.Size())
	h := newGateHarness(t, config).start()
	h.gate.Add(h.job())
	h.gate.Add(h.job())
	third := h.job()
	h.gate.Add(third)
	if reasons := h.reasons(); !slices.Equal(reasons, []outcome.Reason{outcome.QueueFull}) {
		t.Fatalf("drops = %v, want queue_full", reasons)
	}
	if h.breaker.dropped[0] != third.ID {
		t.Error("the dropped job wasn't reported to the trial tracker")
	}
	h.progress.set(100, nil)
	h.take(t)
	h.gate.Add(h.job())
	if len(h.reasons()) != 1 {
		t.Error("a job was dropped after a worker freed room")
	}
}

func TestGateAgeDrops(t *testing.T) {
	h := newGateHarness(t, testGateConfig).start()
	old := h.job()
	old.Created = time.Now().Add(-31 * time.Second)
	h.gate.Add(old)
	waitFor(t, func() bool { return len(h.reasons()) == 1 })
	if reasons := h.reasons(); reasons[0] != outcome.LagExceededGateWindow {
		t.Errorf("drop = %v", reasons)
	}

	reply := make(chan model.JobReply, 1)
	recheck := h.job()
	recheck.Created, recheck.Stamp, recheck.Reply = time.Now().Add(-31*time.Second), 500, reply
	h.gate.Add(recheck)
	select {
	case answer := <-reply:
		if answer.Dropped != outcome.LagExceededGateWindow {
			t.Errorf("recheck reply = %v", answer.Dropped)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no reply for the dropped recheck job")
	}
	if len(h.reasons()) != 1 {
		t.Error("the recheck job's drop was counted")
	}
}

func TestGateRecheckJobSkipsStamping(t *testing.T) {
	h := newGateHarness(t, testGateConfig).start()
	recheck := h.job()
	recheck.Stamp, recheck.Reply = 5, make(chan model.JobReply, 1)
	h.gate.Add(recheck)
	h.progress.set(5, nil)
	if job := h.take(t); job.ID != recheck.ID || job.Stamp != 5 {
		t.Errorf("ready job = %+v", job)
	}
	if len(h.stamper.calls()) != 0 {
		t.Error("a job with a stamp was stamped again")
	}
}

func TestGatePollErrors(t *testing.T) {
	t.Run("no progress isn't a failure", func(t *testing.T) {
		h := newGateHarness(t, testGateConfig).start()
		h.progress.set(0, wal.ErrNoProgress)
		h.gate.Add(h.job())
		waitFor(t, func() bool { return h.progress.pollCount() > 3 })
		if successes, failures := h.breaker.counts(); successes != 0 || failures != 0 {
			t.Errorf("breaker saw %d successes, %d failures", successes, failures)
		}
	})
	t.Run("a failed poll is a breaker failure", func(t *testing.T) {
		h := newGateHarness(t, testGateConfig).start()
		h.progress.set(0, errors.New("connection refused"))
		h.gate.Add(h.job())
		waitFor(t, func() bool { _, failures := h.breaker.counts(); return failures > 0 })
	})
	t.Run("a failed stamp is retried", func(t *testing.T) {
		h := newGateHarness(t, testGateConfig).start()
		h.stamper.mutex.Lock()
		h.stamper.err = errors.New("primary unreachable")
		h.stamper.mutex.Unlock()
		h.gate.Add(h.job())
		waitFor(t, func() bool { return len(h.stamper.calls()) > 1 })
		h.stamper.mutex.Lock()
		h.stamper.err = nil
		h.stamper.mutex.Unlock()
		waitFor(t, func() bool { return h.waitingCount() == 1 })
	})
}

func TestGateIdlePoll(t *testing.T) {
	h := newGateHarness(t, testGateConfig).start()
	h.progress.set(40, nil)
	h.gate.IdleSampled()
	waitFor(t, func() bool { return h.progress.pollCount() == 1 })
	waitFor(t, func() bool { return testutil.ToFloat64(h.metrics.ShadowLagBytes) == 60 })
}

func TestGateDrainAll(t *testing.T) {
	h := newGateHarness(t, testGateConfig).start()
	h.gate.Add(h.job())
	waitFor(t, func() bool { return h.waitingCount() == 1 })
	h.gate.Add(h.job())
	h.gate.DrainAll(outcome.Drain)
	h.gate.Add(h.job())
	waitFor(t, func() bool { return len(h.reasons()) == 3 })
	for _, reason := range h.reasons() {
		if reason != outcome.Drain {
			t.Errorf("drop = %s, want drain", reason)
		}
	}
	if _, ok := h.gate.Next(t.Context()); ok {
		t.Error("Next returned a job after DrainAll")
	}
	if jobs, bytes := h.gate.Depth(); jobs != 0 || bytes != 0 {
		t.Errorf("depth after drain = %d jobs, %d bytes", jobs, bytes)
	}
}
