package wal

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/testutil"
)

var start = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

// countingReader returns 1000, 2000, 3000 and so on, and records when it was
// called.
type countingReader struct {
	clock *testutil.ManualClock
	mu    sync.Mutex
	calls []time.Time
}

func (r *countingReader) CurrentInsertLSN(context.Context) (model.LSN, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, r.clock.Now())
	return model.LSN(1000 * len(r.calls)), nil
}

func (r *countingReader) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

type recordingCharger struct {
	mu     sync.Mutex
	charge map[string]int
}

func (c *recordingCharger) Charge(kind string, _ time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.charge == nil {
		c.charge = map[string]int{}
	}
	c.charge[kind]++
}

type samplerFixture struct {
	clock   *testutil.ManualClock
	reader  *countingReader
	charger *recordingCharger
	sampler *Sampler
	cancel  context.CancelFunc
}

func startSampler(t *testing.T) *samplerFixture {
	t.Helper()
	clock := testutil.NewManualClock(start)
	reader := &countingReader{clock: clock}
	charger := &recordingCharger{}
	sampler := NewSampler(reader, clock, charger, SamplerConfig{
		Interval:     100 * time.Millisecond,
		IdleInterval: 10 * time.Second,
	})
	ctx, cancel := context.WithCancel(context.Background())
	go sampler.Run(ctx)
	t.Cleanup(cancel)
	setup := &samplerFixture{clock: clock, reader: reader, charger: charger, sampler: sampler, cancel: cancel}
	eventually(t, "idle timer armed", func() bool { return clock.ActiveTimers() >= 1 })
	return setup
}

// eventually waits up to 2 s of real time for a condition set by another
// goroutine.
func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func stampAsync(sampler *Sampler, after time.Time) <-chan model.LSN {
	result := make(chan model.LSN, 1)
	go func() {
		lsn, err := sampler.Stamp(context.Background(), after)
		if err == nil {
			result <- lsn
		}
	}()
	return result
}

func TestNoSampleWithoutDemand(t *testing.T) {
	setup := startSampler(t)
	setup.clock.Advance(9 * time.Second)
	time.Sleep(20 * time.Millisecond)
	if calls := setup.reader.callCount(); calls != 0 {
		t.Fatalf("sampled %d times with no demand before the idle interval", calls)
	}
	idleSamples := make(chan struct{}, 1)
	setup.sampler.OnIdleSample(func() { idleSamples <- struct{}{} })
	setup.clock.Advance(time.Second)
	select {
	case <-idleSamples:
	case <-time.After(2 * time.Second):
		t.Fatal("no idle sample after the idle interval")
	}
	if calls := setup.reader.callCount(); calls != 1 {
		t.Fatalf("expected one idle sample, got %d", calls)
	}
}

func TestStampUsesSampleStartedAfter(t *testing.T) {
	setup := startSampler(t)
	stamp := stampAsync(setup.sampler, start.Add(-time.Millisecond))
	select {
	case lsn := <-stamp:
		if lsn != 1000 {
			t.Fatalf("got stamp %v, want the first sample", lsn)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stamp not answered")
	}
	if setup.charger.charge["sampler"] != 1 {
		t.Fatalf("each sample must be charged once, got %v", setup.charger.charge)
	}
}

func TestStampWaitsForLaterSample(t *testing.T) {
	setup := startSampler(t)
	first := stampAsync(setup.sampler, start.Add(-time.Millisecond))
	<-first
	// A response that completed at the first sample's start needs a sample
	// that started later, and the next one is at most once per interval.
	second := stampAsync(setup.sampler, start)
	eventually(t, "interval timer armed", func() bool { return setup.clock.ActiveTimers() >= 2 })
	select {
	case lsn := <-second:
		t.Fatalf("answered with %v before the interval passed", lsn)
	case <-time.After(20 * time.Millisecond):
	}
	setup.clock.Advance(100 * time.Millisecond)
	select {
	case lsn := <-second:
		if lsn != 2000 {
			t.Fatalf("got %v, want the second sample", lsn)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stamp not answered after the interval")
	}
}

func TestOneSampleAnswersManyWaiters(t *testing.T) {
	setup := startSampler(t)
	var stamps []<-chan model.LSN
	for range 20 {
		stamps = append(stamps, stampAsync(setup.sampler, start.Add(-time.Second)))
	}
	for _, stamp := range stamps {
		select {
		case <-stamp:
		case <-time.After(2 * time.Second):
			t.Fatal("waiter not answered")
		}
	}
	if calls := setup.reader.callCount(); calls > 2 {
		t.Fatalf("20 concurrent waiters took %d samples", calls)
	}
}

func TestLag(t *testing.T) {
	clock := testutil.NewManualClock(start)
	sampler := NewSampler(nil, clock, nil, SamplerConfig{Interval: time.Millisecond, IdleInterval: time.Second})
	sampler.samples = []Sample{
		{Started: start, LSN: 1000},
		{Started: start.Add(time.Second), LSN: 2000},
		{Started: start.Add(2 * time.Second), LSN: 3000},
	}
	clock.Advance(3 * time.Second)
	bytes, seconds := sampler.Lag(1500)
	if bytes != 1500 || seconds != 2 {
		t.Fatalf("Lag(1500) = %d bytes, %.1f s; want 1500 bytes, 2 s", bytes, seconds)
	}
	if bytes, seconds := sampler.Lag(3000); bytes != 0 || seconds != 0 {
		t.Fatalf("a caught-up shadow has lag %d bytes, %.1f s", bytes, seconds)
	}
}
