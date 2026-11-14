package shadow

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	testclock "github.com/hrbn/understudy/internal/testutil"
)

// answeringPath stands in for the shadow path: it keeps each job and, unless
// isSilent, answers it at once with reply.
type answeringPath struct {
	mutex    sync.Mutex
	jobs     []model.Job
	reply    model.JobReply
	isSilent bool
}

func (p *answeringPath) Submit(job model.Job) {
	p.mutex.Lock()
	p.jobs = append(p.jobs, job)
	p.mutex.Unlock()
	if !p.isSilent {
		sendReply(job, p.reply)
	}
}

func (p *answeringPath) submitted() []model.Job {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return append([]model.Job(nil), p.jobs...)
}

var recheckQuery = model.Query{SQL: "SELECT balance FROM accounts WHERE id = $1", Shape: "balance"}

func TestRecheckJobCarriesTheStampAndAReplyChannel(t *testing.T) {
	path := &answeringPath{}
	clock := testclock.NewManualClock(startTime)
	submitter := NewRecheckSubmitter(path, clock)

	if _, err := submitter.Query(context.Background(), recheckQuery, 0x1_0000_0020); err != nil {
		t.Fatalf("Query: %v", err)
	}
	if _, err := submitter.Query(context.Background(), recheckQuery, 0x1_0000_0040); err != nil {
		t.Fatalf("Query: %v", err)
	}

	jobs := path.submitted()
	if len(jobs) != 2 {
		t.Fatalf("submitted %d jobs, want 2", len(jobs))
	}
	first, second := jobs[0], jobs[1]
	if first.Stamp != 0x1_0000_0020 || second.Stamp != 0x1_0000_0040 {
		t.Errorf("stamps = %v, %v; want the ones passed in", first.Stamp, second.Stamp)
	}
	if !first.IsRecheck() {
		t.Error("the job has no reply channel, so dispatch would count it as a statement")
	}
	if first.Query.SQL != recheckQuery.SQL || first.Query.Shape != recheckQuery.Shape {
		t.Errorf("query = %+v, want %+v", first.Query, recheckQuery)
	}
	if !first.Created.Equal(startTime) {
		t.Errorf("created = %v, want the clock's time %v", first.Created, startTime)
	}
	for _, job := range jobs {
		if job.ID&recheckJobIDs == 0 {
			t.Errorf("job ID %#x lacks the top bit, so it could equal a classifier job's ID", job.ID)
		}
	}
	if first.ID == second.ID {
		t.Errorf("both jobs have ID %#x", first.ID)
	}
}

func TestRecheckQueryReturnsTheReply(t *testing.T) {
	t.Run("result", func(t *testing.T) {
		want := model.Result{Duration: 3 * time.Millisecond}
		path := &answeringPath{reply: model.JobReply{Result: want}}
		got, err := NewRecheckSubmitter(path, testclock.NewManualClock(startTime)).
			Query(context.Background(), recheckQuery, 1)
		if err != nil {
			t.Fatalf("Query: %v", err)
		}
		if got.Duration != want.Duration {
			t.Errorf("duration = %v, want %v", got.Duration, want.Duration)
		}
	})

	t.Run("statement error", func(t *testing.T) {
		statementErr := errors.New("canceling statement due to statement timeout")
		path := &answeringPath{reply: model.JobReply{Err: statementErr}}
		_, err := NewRecheckSubmitter(path, testclock.NewManualClock(startTime)).
			Query(context.Background(), recheckQuery, 1)
		if !errors.Is(err, statementErr) {
			t.Errorf("err = %v, want %v", err, statementErr)
		}
	})

	t.Run("dropped", func(t *testing.T) {
		path := &answeringPath{reply: model.JobReply{Dropped: outcome.LagExceededGateWindow}}
		_, err := NewRecheckSubmitter(path, testclock.NewManualClock(startTime)).
			Query(context.Background(), recheckQuery, 1)
		var dropped *DroppedError
		if !errors.As(err, &dropped) {
			t.Fatalf("err = %v, want a *DroppedError", err)
		}
		if dropped.Reason != outcome.LagExceededGateWindow {
			t.Errorf("reason = %s, want %s", dropped.Reason, outcome.LagExceededGateWindow)
		}
	})
}

func TestRecheckQueryStopsWaitingWhenItsContextEnds(t *testing.T) {
	path := &answeringPath{isSilent: true}
	submitter := NewRecheckSubmitter(path, testclock.NewManualClock(startTime))
	ctx, cancel := context.WithCancel(context.Background())

	result := make(chan error, 1)
	go func() {
		_, err := submitter.Query(ctx, recheckQuery, 1)
		result <- err
	}()
	for len(path.submitted()) == 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()

	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Query kept waiting after its context ended")
	}

	// The path can still answer the abandoned job without blocking, because
	// the channel has room for one reply.
	job := path.submitted()[0]
	answered := make(chan struct{})
	go func() {
		sendReply(job, model.JobReply{})
		sendReply(job, model.JobReply{})
		close(answered)
	}()
	select {
	case <-answered:
	case <-time.After(5 * time.Second):
		t.Fatal("answering an abandoned recheck job blocked")
	}
}

func TestTrippedBreakerDropsARecheckWithoutCountingIt(t *testing.T) {
	h := newAdmissionHarness(t)
	h.trip()
	before := len(h.outcomes.Outcomes())

	_, err := NewRecheckSubmitter(h.admission, h.clock).Query(context.Background(), recheckQuery, 1)

	var dropped *DroppedError
	if !errors.As(err, &dropped) {
		t.Fatalf("err = %v, want a *DroppedError", err)
	}
	if dropped.Reason != outcome.BreakerOpen {
		t.Errorf("reason = %s, want %s", dropped.Reason, outcome.BreakerOpen)
	}
	if h.gate.count() != 0 {
		t.Errorf("gate received %d jobs from a tripped breaker", h.gate.count())
	}
	if after := len(h.outcomes.Outcomes()); after != before {
		t.Errorf("the drop was counted as %d statement outcomes; a recheck isn't a statement", after-before)
	}
}
