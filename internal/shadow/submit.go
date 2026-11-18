package shadow

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
)

// JobSubmitter takes a job into the shadow path; *Admission is the
// implementation.
type JobSubmitter interface {
	Submit(job model.Job)
}

// recheckJobIDs start with the top bit set. The classifier numbers its jobs
// from 1, and admission tracks half-open trials by job ID, so the two
// sequences must not meet.
const recheckJobIDs = uint64(1) << 63

// DroppedError is a recheck job that admission, the gate or a worker dropped
// before it ran.
type DroppedError struct {
	Reason outcome.Reason
}

func (e *DroppedError) Error() string {
	return fmt.Sprintf("shadow job dropped: %s", e.Reason)
}

// RecheckSubmitter runs S′, the shadow read of a recheck round, as an
// ordinary shadow job (Recheck in the design). The job goes through
// admission, the gate and the workers like any other, so the breaker, the
// drain and the gate's age and byte bounds apply to it; it carries a stamp,
// so the gate holds it until the shadow has applied past that position. It
// implements recheck.ShadowQuerier.
type RecheckSubmitter struct {
	jobs   JobSubmitter
	clock  model.Clock
	nextID atomic.Uint64
}

// NewRecheckSubmitter returns a submitter that sends jobs to jobs.
func NewRecheckSubmitter(jobs JobSubmitter, clock model.Clock) *RecheckSubmitter {
	return &RecheckSubmitter{jobs: jobs, clock: clock}
}

// Query submits query with stamp and waits for its reply. A dropped job
// returns a *DroppedError. When ctx ends first, the job stays in the shadow
// path until it runs or is dropped; its reply goes into the channel's one
// slot, which nothing reads.
func (s *RecheckSubmitter) Query(ctx context.Context, query model.Query, stamp model.LSN) (model.Result, error) {
	reply := make(chan model.JobReply, 1)
	s.jobs.Submit(model.Job{
		ID:      recheckJobIDs | s.nextID.Add(1),
		Query:   query,
		Stamp:   stamp,
		Created: s.clock.Now(),
		Reply:   reply,
	})
	select {
	case answer := <-reply:
		if answer.Dropped != 0 {
			return model.Result{}, &DroppedError{Reason: answer.Dropped}
		}
		return answer.Result, answer.Err
	case <-ctx.Done():
		return model.Result{}, ctx.Err()
	}
}
