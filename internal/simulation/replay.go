package simulation

import (
	"context"
	"slices"

	"infershift/internal/model"
	"infershift/internal/planner"
)

type ReplayRequest struct {
	RequestID, PlanID, Digest string
	PropagationMS, DrainMS    int64
}

type Candidate struct {
	tenant, experiment string
	request            model.Evaluation
	decision           model.Decision
	budget             planner.ReplayBudget
}

type Counterexample struct {
	Reason, Pool, Resource                   string
	AtMS, ArrivalMS, Sequence, Actual, Limit int64
}

type Stage struct {
	Groups                                                             map[string]int64 `json:",omitempty"`
	Delivered                                                          int64            `json:",omitempty"`
	OffsetMS, StartMS, LastReleaseMS, Attempts, Retries, UnassignedRPS int64
	Charges                                                            map[string]int64
	Routes                                                             []RouteUsage
}

type RouteUsage struct {
	running                       int64
	Limit                         model.Limit
	Starts, Retries, PeakInFlight int64
	nextStart, nextRetry          int64
}

type Summary struct {
	Logical, Attempts, Retries, Delivered, Good, Rejected, Timeout, Interrupted, Cancelled int64
}

type Validation struct {
	Scenario, State           string
	Gaps                      []string
	Baseline, Cold, Candidate Summary
	First                     *Counterexample
	Stages                    []Stage
}

func (m Metrics) summary() Summary {
	return Summary{m.Logical, m.Attempts, m.Retries, m.Delivered, m.Good, m.Rejected, m.Timeout, m.Interrupted, m.Cancelled}
}

func BindCandidate(ctx context.Context, b planner.Bundle, x Experiment, e model.Evaluation, r planner.Result) (*Candidate, error) {
	ref := x.Candidate
	if ref == nil || !model.ID.MatchString(ref.RequestID) || !model.ID.MatchString(ref.PlanID) || !model.Digest.MatchString(ref.Digest) || min(ref.PropagationMS, ref.DrainMS) < 0 || max(ref.PropagationMS, ref.DrainMS) > 60000 || !slices.Equal(x.Strategies, []string{"queue", "cold"}) {
		return nil, model.Fail(400, "invalid-candidate-replay")
	}
	if ref.RequestID != e.RequestID || ref.PlanID != r.Decision.PlanID || ref.Digest != model.Hash(r.Decision) || x.Snapshot != e.Snapshot || !slices.Contains(e.Failed, x.Failure) {
		return nil, model.Fail(409, "candidate-mismatch")
	}
	var additional []string
	for _, t := range x.Traffic {
		if !t.Protected {
			additional = append(additional, t.Class)
		}
	}
	budget, err := b.ReplayBudget(ctx, e, r, x.Class, additional...)
	if err != nil {
		return nil, err
	}
	return &Candidate{tenant: b.Tenant, experiment: model.Hash(x), request: e, decision: r.Decision, budget: budget}, nil
}

func (x Experiment) Runs(b planner.Bundle) int {
	if x.Candidate != nil {
		return 3 * len(b.Snapshot.Scenarios)
	}
	return len(x.Strategies)
}

func CompareCandidate(ctx context.Context, b planner.Bundle, x Experiment, c *Candidate, progress func(int) error) (Comparison, error) {
	if c == nil || x.Candidate == nil || b.Tenant != c.tenant || c.experiment != model.Hash(x) || x.Candidate.Digest != model.Hash(c.decision) || !b.Binds(c.request) {
		return Comparison{}, model.Fail(409, "candidate-mismatch")
	}
	return compare(ctx, b, x, c, progress)
}
