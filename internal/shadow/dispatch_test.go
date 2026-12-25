package shadow

import (
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/hrbn/understudy/internal/catalog"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/telemetry"
)

type recordedClass struct {
	shape   string
	class   outcome.Class
	example *model.Example
}

// classOutcomes records outcomes and classes.
type classOutcomes struct {
	mutex     sync.Mutex
	outcomes  []recordedOutcome
	classes   []recordedClass
	latencies [][2]time.Duration
}

type recordedOutcome struct {
	shape  string
	result outcome.Outcome
	reason outcome.Reason
}

func (o *classOutcomes) Seen() {}

func (o *classOutcomes) DescribeShape(string, string) {}

func (o *classOutcomes) ObserveLatency(primary, shadow time.Duration) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	o.latencies = append(o.latencies, [2]time.Duration{primary, shadow})
}

func (o *classOutcomes) Outcome(shape string, _ outcome.Kind, result outcome.Outcome, reason outcome.Reason) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	o.outcomes = append(o.outcomes, recordedOutcome{shape, result, reason})
}

func (o *classOutcomes) Class(shape string, class outcome.Class, example *model.Example) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	o.classes = append(o.classes, recordedClass{shape, class, example})
}

type recordingCandidates struct {
	candidates []model.Candidate
}

func (c *recordingCandidates) Offer(candidate model.Candidate) {
	c.candidates = append(c.candidates, candidate)
}

type dispatchHarness struct {
	dispatcher *Dispatcher
	outcomes   *classOutcomes
	candidates *recordingCandidates
	breaker    *countingBreaker
	metrics    *telemetry.Metrics
}

func newDispatchHarness(allowed func(primary, shadow model.Column) bool) *dispatchHarness {
	primary := catalog.NewSnapshot(catalog.Parts{ID: 1, Types: []catalog.Type{{OID: 20001, Schema: "public", Name: "money_amount"}}})
	shadow := catalog.NewSnapshot(catalog.Parts{ID: 1, Types: []catalog.Type{{OID: 30005, Schema: "public", Name: "money_amount"}}})
	h := &dispatchHarness{
		outcomes: &classOutcomes{}, candidates: &recordingCandidates{}, breaker: &countingBreaker{},
		metrics: telemetry.NewMetrics(),
	}
	types := NewTypeMapper(func() *catalog.Snapshot { return primary }, func() *catalog.Snapshot { return shadow })
	h.dispatcher = NewDispatcher(h.outcomes, h.candidates, h.breaker, types, allowed, slog.New(slog.DiscardHandler), h.metrics)
	return h
}

func digestOf(rows int64, canonical, raw uint64, columns ...model.Column) model.Digest {
	if columns == nil {
		columns = []model.Column{{Name: "id", TypeOID: 23}}
	}
	return model.Digest{RowCount: rows, Canonical: model.Hash128{Lo: canonical}, Raw: model.Hash128{Lo: raw}, Columns: columns}
}

func jobWithP0(p0 model.Result) model.Job {
	return model.Job{ID: 1, Query: model.Query{SQL: "SELECT id FROM accounts", Shape: "shape"}, P0: p0, Stamp: 42}
}

func (h *dispatchHarness) only(t *testing.T) recordedOutcome {
	t.Helper()
	if len(h.outcomes.outcomes) != 1 {
		t.Fatalf("outcomes = %+v, want one", h.outcomes.outcomes)
	}
	return h.outcomes.outcomes[0]
}

func TestDispatchShadowFailures(t *testing.T) {
	cases := []struct {
		name         string
		sqlstate     model.SQLSTATE
		err          error
		result       outcome.Outcome
		reason       outcome.Reason
		isBreakerBad bool
	}{
		{name: "connection error", err: errors.New("EOF"), result: outcome.Dropped, reason: outcome.ShadowFailed, isBreakerBad: true},
		{name: "infrastructure", sqlstate: "57P01", result: outcome.Dropped, reason: outcome.ShadowFailed, isBreakerBad: true},
		{name: "out of memory", sqlstate: "53200", result: outcome.Dropped, reason: outcome.ShadowFailed, isBreakerBad: true},
		{name: "statement timeout", sqlstate: "57014", result: outcome.Dropped, reason: outcome.ShadowTimeout},
		{name: "lock timeout", sqlstate: "55P03", result: outcome.Dropped, reason: outcome.ShadowTimeout},
		{name: "permission", sqlstate: "42501", result: outcome.Skipped, reason: outcome.PermissionDenied},
		{name: "undefined table", sqlstate: "42P01", result: outcome.Skipped, reason: outcome.PermissionDenied},
		{name: "read-only violation", sqlstate: "25006", result: outcome.Skipped, reason: outcome.WriteBlocked},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			h := newDispatchHarness(nil)
			h.dispatcher.Dispatch(jobWithP0(model.Result{Digest: digestOf(1, 1, 1)}), model.Result{SQLSTATE: test.sqlstate}, test.err)
			got := h.only(t)
			if got.result != test.result || got.reason != test.reason {
				t.Errorf("counted %s %s, want %s %s", got.result, got.reason, test.result, test.reason)
			}
			if isSuccess := h.breaker.finished[1]; isSuccess == test.isBreakerBad {
				t.Errorf("breaker saw success = %v", isSuccess)
			}
			if len(h.candidates.candidates) != 0 {
				t.Error("a shadow failure became a candidate")
			}
		})
	}
}

func TestDispatchFirstPass(t *testing.T) {
	t.Run("match", func(t *testing.T) {
		h := newDispatchHarness(nil)
		h.dispatcher.Dispatch(jobWithP0(model.Result{Digest: digestOf(3, 7, 7)}), model.Result{Digest: digestOf(3, 7, 7)}, nil)
		if got := h.only(t); got.result != outcome.Shadowed || got.reason != 0 {
			t.Errorf("counted %+v", got)
		}
		if len(h.outcomes.classes) != 1 || h.outcomes.classes[0].class != outcome.Match {
			t.Errorf("classes = %+v", h.outcomes.classes)
		}
		if !h.breaker.finished[1] {
			t.Error("a match wasn't reported to the breaker as a success")
		}
		if got := testutil.ToFloat64(h.metrics.Comparisons.WithLabelValues("match")); got != 1 {
			t.Errorf("comparisons{match} = %v", got)
		}
	})
	t.Run("latency of a shadowed statement", func(t *testing.T) {
		h := newDispatchHarness(nil)
		primary := model.Result{Digest: digestOf(3, 7, 7), Duration: 2 * time.Millisecond}
		h.dispatcher.Dispatch(jobWithP0(primary), model.Result{Digest: digestOf(3, 7, 7), Duration: 5 * time.Millisecond}, nil)
		want := [2]time.Duration{2 * time.Millisecond, 5 * time.Millisecond}
		if len(h.outcomes.latencies) != 1 || h.outcomes.latencies[0] != want {
			t.Errorf("latencies = %v, want [%v]", h.outcomes.latencies, want)
		}
		for _, side := range []string{"primary", "shadow"} {
			if got := testutil.CollectAndCount(h.metrics.StatementDuration.WithLabelValues(side).(prometheus.Histogram)); got != 1 {
				t.Errorf("statement_duration_seconds{side=%s} has %d series, want 1", side, got)
			}
		}
	})
	t.Run("no latency for a failed shadow job", func(t *testing.T) {
		h := newDispatchHarness(nil)
		h.dispatcher.Dispatch(jobWithP0(model.Result{Digest: digestOf(3, 7, 7)}), model.Result{}, errors.New("connection reset"))
		if len(h.outcomes.latencies) != 0 {
			t.Errorf("latencies = %v, want none", h.outcomes.latencies)
		}
	})
	t.Run("representation", func(t *testing.T) {
		h := newDispatchHarness(nil)
		h.dispatcher.Dispatch(jobWithP0(model.Result{Digest: digestOf(3, 7, 7)}), model.Result{Digest: digestOf(3, 7, 8)}, nil)
		if len(h.outcomes.classes) != 1 || h.outcomes.classes[0].class != outcome.Representation {
			t.Errorf("classes = %+v", h.outcomes.classes)
		}
		if got := testutil.ToFloat64(h.metrics.Comparisons.WithLabelValues("representation")); got != 1 {
			t.Errorf("comparisons{representation} = %v", got)
		}
	})
	t.Run("candidate", func(t *testing.T) {
		h := newDispatchHarness(nil)
		shadow := model.Result{Digest: digestOf(3, 9, 9), Rows: [][][]byte{{[]byte("1")}}}
		h.dispatcher.Dispatch(jobWithP0(model.Result{Digest: digestOf(3, 7, 7)}), shadow, nil)
		if got := h.only(t); got.result != outcome.Shadowed {
			t.Errorf("counted %+v", got)
		}
		if len(h.candidates.candidates) != 1 {
			t.Fatal("no candidate")
		}
		candidate := h.candidates.candidates[0]
		if candidate.Stamp != 42 || len(candidate.S.Rows) != 1 || candidate.Query.Shape != "shape" {
			t.Errorf("candidate = %+v", candidate)
		}
		if len(h.outcomes.classes) != 0 {
			t.Error("a candidate recorded a class before its recheck")
		}
	})
	t.Run("both fail the same way", func(t *testing.T) {
		h := newDispatchHarness(nil)
		h.dispatcher.Dispatch(jobWithP0(model.Result{SQLSTATE: "22012"}), model.Result{SQLSTATE: "22012"}, nil)
		if len(h.outcomes.classes) != 1 || h.outcomes.classes[0].class != outcome.Match {
			t.Errorf("classes = %+v", h.outcomes.classes)
		}
	})
	t.Run("only the shadow fails with a query error", func(t *testing.T) {
		h := newDispatchHarness(nil)
		h.dispatcher.Dispatch(jobWithP0(model.Result{Digest: digestOf(1, 1, 1)}), model.Result{SQLSTATE: "22012"}, nil)
		if len(h.candidates.candidates) != 1 {
			t.Error("a shadow-only query error isn't a candidate")
		}
	})
	t.Run("column shape", func(t *testing.T) {
		h := newDispatchHarness(nil)
		p0 := digestOf(1, 1, 1, model.Column{Name: "amount", TypeOID: 1700, TypeModifier: 1179658})
		shadow := digestOf(1, 1, 1, model.Column{Name: "amount", TypeOID: 1700, TypeModifier: 1179654})
		h.dispatcher.Dispatch(jobWithP0(model.Result{Digest: p0}), model.Result{Digest: shadow}, nil)
		if len(h.outcomes.classes) != 1 || h.outcomes.classes[0].class != outcome.ColumnShape || h.outcomes.classes[0].example == nil {
			t.Errorf("classes = %+v", h.outcomes.classes)
		}
		if len(h.candidates.candidates) != 0 {
			t.Error("a column-shape mismatch became a candidate")
		}
	})
	t.Run("allowed column shape", func(t *testing.T) {
		h := newDispatchHarness(func(model.Column, model.Column) bool { return true })
		p0 := digestOf(1, 1, 1, model.Column{Name: "amount", TypeOID: 1700, TypeModifier: 1179658})
		shadow := digestOf(1, 1, 1, model.Column{Name: "amount", TypeOID: 1700, TypeModifier: 1179654})
		h.dispatcher.Dispatch(jobWithP0(model.Result{Digest: p0}), model.Result{Digest: shadow}, nil)
		if len(h.outcomes.classes) != 1 || h.outcomes.classes[0].class != outcome.Match {
			t.Errorf("classes = %+v", h.outcomes.classes)
		}
	})
	t.Run("user-defined types compare by name", func(t *testing.T) {
		h := newDispatchHarness(nil)
		p0 := digestOf(1, 1, 1, model.Column{Name: "balance", TypeOID: 20001})
		shadow := digestOf(1, 1, 1, model.Column{Name: "balance", TypeOID: 30005})
		h.dispatcher.Dispatch(jobWithP0(model.Result{Digest: p0}), model.Result{Digest: shadow}, nil)
		if len(h.outcomes.classes) != 1 || h.outcomes.classes[0].class != outcome.Match {
			t.Errorf("classes = %+v", h.outcomes.classes)
		}
	})
	t.Run("a shadow type the primary lacks", func(t *testing.T) {
		h := newDispatchHarness(nil)
		p0 := digestOf(1, 1, 1, model.Column{Name: "balance", TypeOID: 20001})
		shadow := digestOf(1, 1, 1, model.Column{Name: "balance", TypeOID: 20001 + 1})
		h.dispatcher.Dispatch(jobWithP0(model.Result{Digest: p0}), model.Result{Digest: shadow}, nil)
		if len(h.outcomes.classes) != 1 || h.outcomes.classes[0].class != outcome.ColumnShape {
			t.Errorf("classes = %+v", h.outcomes.classes)
		}
	})
}

func TestDispatchRecheckJob(t *testing.T) {
	for _, test := range []struct {
		name   string
		result model.Result
		err    error
		isOK   bool
	}{
		{name: "answer", result: model.Result{Digest: digestOf(1, 1, 1)}, isOK: true},
		{name: "failure", err: errors.New("EOF")},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := newDispatchHarness(nil)
			reply := make(chan model.JobReply, 1)
			job := jobWithP0(model.Result{Digest: digestOf(1, 1, 1)})
			job.Reply = reply
			h.dispatcher.Dispatch(job, test.result, test.err)
			answer := <-reply
			if answer.Err != test.err || answer.Result.Digest.RowCount != test.result.Digest.RowCount {
				t.Errorf("reply = %+v", answer)
			}
			if len(h.outcomes.outcomes) != 0 || len(h.outcomes.classes) != 0 || len(h.candidates.candidates) != 0 {
				t.Error("a recheck job was counted")
			}
			if isSuccess, found := h.breaker.finished[1]; !found || isSuccess != test.isOK {
				t.Errorf("breaker report = %v, %v", isSuccess, found)
			}
		})
	}
}

func TestDispatchDrain(t *testing.T) {
	h := newDispatchHarness(nil)
	h.dispatcher.Dispatch(jobWithP0(model.Result{}), model.Result{}, ErrDrained)
	if got := h.only(t); got.result != outcome.Dropped || got.reason != outcome.Drain {
		t.Errorf("counted %+v", got)
	}
	if successes, failures := h.breaker.counts(); successes+failures != 0 {
		t.Error("a drained job was reported to the breaker")
	}
}
