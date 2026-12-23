package model

import (
	"time"

	"github.com/hrbn/understudy/internal/outcome"
)

// Job is one statement to run on the shadow. It holds no protocol types.
// Classify builds statement jobs from records; from milestone 3 the recheck
// submits jobs with a Reply channel to run S′ through the same path.
type Job struct {
	ID        uint64
	SessionID uint64
	Query     Query
	// P0 is the primary's result: its digest, SQLSTATE and duration, and
	// Completed, the time the gate stamps after.
	P0 Result
	// Stamp is the WAL insert position the shadow must apply before the job
	// runs. The gate sets it, unless the job arrives with one (a recheck).
	Stamp   LSN
	Created time.Time
	// Reply is set only on recheck jobs. Such a job isn't counted as a
	// statement: its result, or the reason it was dropped, goes on the
	// channel, which must have room for one reply.
	Reply chan<- JobReply
}

// JobReply is the answer to a recheck job.
type JobReply struct {
	Result Result
	Err    error
	// Dropped is set when admission, the gate or a worker dropped the job.
	Dropped outcome.Reason
}

// IsRecheck reports whether the job carries a reply channel.
func (j *Job) IsRecheck() bool { return j.Reply != nil }

// jobOverhead approximates the fixed bytes of a job and its slices, so a
// flood of tiny jobs still fills the gate's byte bound.
const jobOverhead = 256

// Size is the bytes the job holds, which the gate's byte bound counts.
func (j *Job) Size() int {
	size := jobOverhead + len(j.Query.SQL) + len(j.Query.Shape)
	for _, value := range j.Query.Params {
		size += len(value)
	}
	for _, setting := range j.Query.Settings {
		size += len(setting.Name) + len(setting.Value)
	}
	size += 2*len(j.Query.ParamFormats) + 4*len(j.Query.ParamOIDs) + 2*len(j.Query.ResultFormats)
	return size + 32*len(j.P0.Digest.Columns)
}
