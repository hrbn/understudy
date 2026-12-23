package shadow

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/telemetry"
	testclock "github.com/hrbn/understudy/internal/testutil"
)

var testBreaker = BreakerConfig{
	Window: 10 * time.Second, MinAttempts: 20, FailureRatio: 0.5,
	OpenPeriod: 30 * time.Second, MaxOpenPeriod: 5 * time.Minute, Trials: 5,
}

var startTime = time.Unix(1_700_000_000, 0)

// recordingGate is the JobAdder admission sends admitted jobs to.
type recordingGate struct {
	mutex sync.Mutex
	jobs  []model.Job
}

func (g *recordingGate) Add(job model.Job) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.jobs = append(g.jobs, job)
}

func (g *recordingGate) count() int {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	return len(g.jobs)
}

type admissionHarness struct {
	t          *testing.T
	admission  *Admission
	gate       *recordingGate
	outcomes   *testclock.RecordingOutcomes
	clock      *testclock.ManualClock
	metrics    *telemetry.Metrics
	readyErr   error
	readyCalls int
	nextJobID  uint64
}

func newAdmissionHarness(t *testing.T) *admissionHarness {
	h := &admissionHarness{
		t: t, gate: &recordingGate{}, outcomes: &testclock.RecordingOutcomes{},
		clock: testclock.NewManualClock(startTime), metrics: telemetry.NewMetrics(),
	}
	h.admission = NewAdmission(testBreaker, h.gate, h.outcomes, func(context.Context) error {
		h.readyCalls++
		return h.readyErr
	}, h.clock, slog.New(slog.DiscardHandler), h.metrics)
	return h
}

func (h *admissionHarness) job() model.Job {
	h.nextJobID++
	return model.Job{ID: h.nextJobID, Query: model.Query{SQL: "SELECT 1", Shape: "shape"}}
}

// submit offers a job and reports whether admission let it through.
func (h *admissionHarness) submit(job model.Job) bool {
	before := h.gate.count()
	h.admission.Submit(job)
	return h.gate.count() > before
}

func (h *admissionHarness) attempts(successes, failures int) {
	for range successes {
		h.admission.Attempt(true)
	}
	for range failures {
		h.admission.Attempt(false)
	}
}

func (h *admissionHarness) trip() {
	h.t.Helper()
	h.attempts(9, 11)
	h.expectState(Tripped)
}

// elapse moves the clock and runs the timed transition, as Run does when
// its timer fires.
func (h *admissionHarness) elapse(d time.Duration) {
	h.clock.Advance(d)
	h.admission.expire(context.Background())
}

func (h *admissionHarness) expectState(want State) {
	h.t.Helper()
	if got := h.admission.State(); got != want {
		h.t.Fatalf("state = %s, want %s", got, want)
	}
}

func (h *admissionHarness) lastDrop() outcome.Reason {
	h.t.Helper()
	outcomes := h.outcomes.Outcomes()
	if len(outcomes) == 0 {
		h.t.Fatal("nothing was dropped")
	}
	return outcomes[len(outcomes)-1].Reason
}

func TestBreakerTrips(t *testing.T) {
	t.Run("half the attempts failing doesn't trip", func(t *testing.T) {
		h := newAdmissionHarness(t)
		h.attempts(10, 10)
		h.expectState(Normal)
	})
	t.Run("too few attempts doesn't trip", func(t *testing.T) {
		h := newAdmissionHarness(t)
		h.attempts(0, 19)
		h.expectState(Normal)
	})
	t.Run("over half of 20 trips", func(t *testing.T) {
		h := newAdmissionHarness(t)
		h.trip()
		if h.submit(h.job()) {
			t.Error("a job was admitted while tripped")
		}
		if reason := h.lastDrop(); reason != outcome.BreakerOpen {
			t.Errorf("drop reason = %s", reason)
		}
		if state := testutil.ToFloat64(h.metrics.BreakerState); state != float64(Tripped) {
			t.Errorf("breaker_state = %v", state)
		}
		if count := testutil.ToFloat64(h.metrics.BreakerTransitions.WithLabelValues("tripped")); count != 1 {
			t.Errorf("transitions to tripped = %v", count)
		}
	})
	t.Run("old failures leave the window", func(t *testing.T) {
		h := newAdmissionHarness(t)
		h.attempts(0, 15)
		h.clock.Advance(11 * time.Second)
		h.attempts(10, 5)
		h.expectState(Normal)
	})
	t.Run("job results count", func(t *testing.T) {
		h := newAdmissionHarness(t)
		for range 9 {
			h.admission.JobFinished(h.job(), true)
		}
		for range 11 {
			h.admission.JobFinished(h.job(), false)
		}
		h.expectState(Tripped)
	})
}

func TestBreakerHalfOpen(t *testing.T) {
	t.Run("all trials succeed", func(t *testing.T) {
		h := newAdmissionHarness(t)
		h.trip()
		h.elapse(30 * time.Second)
		h.expectState(HalfOpen)
		var trials []model.Job
		for range testBreaker.Trials {
			job := h.job()
			if !h.submit(job) {
				t.Fatal("a trial was refused")
			}
			trials = append(trials, job)
		}
		if h.submit(h.job()) {
			t.Error("a job beyond the trials was admitted")
		}
		if reason := h.lastDrop(); reason != outcome.BreakerOpen {
			t.Errorf("drop reason = %s", reason)
		}
		for _, job := range trials {
			h.admission.JobFinished(job, true)
		}
		h.expectState(Normal)
		if !h.submit(h.job()) {
			t.Error("a job was refused after the breaker closed")
		}
	})
	t.Run("a failed trial doubles the open period up to the cap", func(t *testing.T) {
		h := newAdmissionHarness(t)
		h.trip()
		period := testBreaker.OpenPeriod
		for _, want := range []time.Duration{60 * time.Second, 120 * time.Second, 240 * time.Second, 300 * time.Second, 300 * time.Second} {
			h.elapse(period - time.Nanosecond)
			h.expectState(Tripped)
			h.elapse(time.Nanosecond)
			h.expectState(HalfOpen)
			job := h.job()
			h.submit(job)
			h.admission.JobFinished(job, false)
			h.expectState(Tripped)
			period = want
		}
	})
	t.Run("closing resets the open period", func(t *testing.T) {
		h := newAdmissionHarness(t)
		h.trip()
		h.elapse(30 * time.Second)
		job := h.job()
		h.submit(job)
		h.admission.JobFinished(job, false)
		h.elapse(60 * time.Second)
		h.expectState(HalfOpen)
		for range testBreaker.Trials {
			job := h.job()
			h.submit(job)
			h.admission.JobFinished(job, true)
		}
		h.expectState(Normal)
		h.trip()
		h.elapse(30 * time.Second)
		h.expectState(HalfOpen)
	})
	t.Run("a failed poll during half-open reopens", func(t *testing.T) {
		h := newAdmissionHarness(t)
		h.trip()
		h.elapse(30 * time.Second)
		h.admission.Attempt(false)
		h.expectState(Tripped)
		h.elapse(30 * time.Second)
		h.expectState(Tripped)
		h.elapse(30 * time.Second)
		h.expectState(HalfOpen)
	})
	t.Run("a dropped trial frees its slot", func(t *testing.T) {
		h := newAdmissionHarness(t)
		h.trip()
		h.elapse(30 * time.Second)
		var trials []model.Job
		for range testBreaker.Trials {
			job := h.job()
			h.submit(job)
			trials = append(trials, job)
		}
		h.admission.JobDropped(trials[0])
		replacement := h.job()
		if !h.submit(replacement) {
			t.Fatal("the replacement trial was refused")
		}
		for _, job := range append(trials[1:], replacement) {
			h.admission.JobFinished(job, true)
		}
		h.expectState(Normal)
	})
	t.Run("no completed trial returns to tripped without doubling", func(t *testing.T) {
		h := newAdmissionHarness(t)
		h.trip()
		h.elapse(30 * time.Second)
		h.expectState(HalfOpen)
		h.submit(h.job())
		h.elapse(30 * time.Second)
		h.expectState(Tripped)
		h.elapse(30 * time.Second)
		h.expectState(HalfOpen)
	})
	t.Run("ready check failure waits another period", func(t *testing.T) {
		h := newAdmissionHarness(t)
		h.readyErr = errors.New("subscription not ready")
		h.trip()
		h.elapse(30 * time.Second)
		h.expectState(Tripped)
		h.readyErr = nil
		h.elapse(29 * time.Second)
		h.expectState(Tripped)
		h.elapse(time.Second)
		h.expectState(HalfOpen)
		if h.readyCalls != 2 {
			t.Errorf("ready check ran %d times, want 2", h.readyCalls)
		}
	})
}

func TestForceTripAndRelease(t *testing.T) {
	h := newAdmissionHarness(t)
	h.admission.ForceTrip("shadow checks failed at startup")
	h.expectState(Tripped)
	h.elapse(10 * time.Minute)
	h.expectState(Tripped)
	if h.readyCalls != 0 {
		t.Error("the ready check ran while forced")
	}
	h.admission.Release("shadow checks passed")
	h.elapse(0)
	h.expectState(HalfOpen)
}

func TestDrain(t *testing.T) {
	for _, from := range []State{Normal, Tripped, HalfOpen} {
		t.Run(from.String(), func(t *testing.T) {
			h := newAdmissionHarness(t)
			switch from {
			case Tripped:
				h.trip()
			case HalfOpen:
				h.trip()
				h.elapse(30 * time.Second)
				h.expectState(HalfOpen)
			}
			h.admission.Drain()
			h.expectState(Draining)
			if h.submit(h.job()) {
				t.Error("a job was admitted while draining")
			}
			if reason := h.lastDrop(); reason != outcome.Drain {
				t.Errorf("drop reason = %s", reason)
			}
			h.attempts(0, 30)
			h.admission.ForceTrip("late failure")
			h.elapse(time.Hour)
			h.expectState(Draining)
		})
	}
}

func TestRecheckJobDropReplies(t *testing.T) {
	h := newAdmissionHarness(t)
	h.trip()
	reply := make(chan model.JobReply, 1)
	job := h.job()
	job.Reply = reply
	h.submit(job)
	if got := (<-reply).Dropped; got != outcome.BreakerOpen {
		t.Errorf("reply reason = %s", got)
	}
	if len(h.outcomes.Outcomes()) != 0 {
		t.Error("a recheck job's drop was counted")
	}
}

// TestRunFiresTimers checks the Run loop against the manual clock.
func TestRunFiresTimers(t *testing.T) {
	h := newAdmissionHarness(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		h.admission.Run(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()
	h.trip()
	waitFor(t, func() bool { return h.clock.ActiveTimers() > 0 })
	h.clock.Advance(30 * time.Second)
	waitFor(t, func() bool { return h.admission.State() == HalfOpen })
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in 5s")
		}
		time.Sleep(time.Millisecond)
	}
}
