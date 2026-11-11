package main

import (
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
)

// The recheck arrives in milestone 3. Until then these stand in for it.

// unverifiedCandidates is the milestone 2 CandidateSink: every first-pass
// difference is recorded as unverified (budget), because nothing rechecks
// it yet.
type unverifiedCandidates struct {
	outcomes model.OutcomeSink
}

func (c unverifiedCandidates) Offer(candidate model.Candidate) {
	c.outcomes.Class(candidate.Query.Shape, outcome.UnverifiedBudget, nil)
}

// primaryTimeDiscarder is the PrimaryTimeObserver until the recheck budget
// exists (milestone 3).
type primaryTimeDiscarder struct{}

func (primaryTimeDiscarder) ObservePrimary(time.Duration) {}
