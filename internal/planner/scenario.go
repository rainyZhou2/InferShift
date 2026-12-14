package planner

import (
	"context"
	"slices"
	"time"

	"infershift/internal/model"
)

type Outcome struct {
	RetryOfferedRPS, RetryRejectedRPS, MaxQueueMS, RecoverySec int64
}

func (s Snapshot) outcomes(ctx context.Context, step model.Step, prior map[string]Budget, proof *Evidence) bool {
	proof.Outcomes = map[string]Outcome{}
	for _, x := range s.Scenarios {
		if ctx.Err() != nil {
			return false
		}
		out := Outcome{RecoverySec: x.RecoverySec}
		for _, l := range step.Limits {
			retries := (l.RPS*x.RetryPermille + 999) / 1000
			out.RetryOfferedRPS += retries
			out.RetryRejectedRPS += max(0, retries-l.Retry)
		}
		for k, r := range s.Resources {
			if proof.Charges[k] == 0 || r.Kind == "KV" || r.Backlog == 0 {
				continue
			}
			cap := r.Capacity
			if pct, ok := x.DeratePermille[k]; ok {
				cap = cap * pct / 1000
			}
			service := cap - r.Protected - r.Pending - prior[k].Used
			if service <= 0 {
				return false
			}
			out.MaxQueueMS = max(out.MaxQueueMS, (r.Backlog*1000+service-1)/service)
		}
		proof.Outcomes[x.Name] = out
	}
	return true
}

func Evaluate(ctx context.Context, e model.Evaluation, id string, b Bundle, existing map[string]Budget, now time.Time) Result {
	return EvaluateEligible(ctx, e, id, b, existing, now, nil)
}

func EvaluateEligible(ctx context.Context, e model.Evaluation, id string, b Bundle, existing map[string]Budget, now time.Time, excluded map[string]bool) Result {
	if ctx.Err() != nil {
		return Unknown(e, id, now, "planning-timeout")
	}
	if reason := b.Check(e, now); reason != "" {
		return Unknown(e, id, now, reason)
	}
	b.Snapshot.Pools = slices.Clone(b.Snapshot.Pools)
	for i, p := range b.Snapshot.Pools {
		b.Snapshot.Pools[i] = b.Policy.EffectivePool(p)
		if excluded[p.ID] {
			b.Snapshot.Pools[i].Healthy = false
		}
	}
	first := allocate(ctx, e, id, b, existing, now)
	if first.Decision.Verdict == "BLOCKED" {
		first.describe(b)
		first.Decision.Proof = model.Hash(first.Evidence)
	}
	if first.Decision.Verdict != "CANDIDATE" {
		return first
	}
	step := first.Decision.Steps[0]
	if e.Mode == "Guarded" {
		group := b.Policy.Cells
		if e.AtomicShards {
			group = b.Policy.AtomicCells
		}
		cells, ok := group(step.Limits, len(first.Evidence.Charges), len(b.Snapshot.Sources))
		if e.AtomicShards {
			if !ok {
				return Unknown(e, id, now, "atomic-shards-unavailable")
			}
			first.Evidence.bindShards(&first.Decision)
		}
		if !ok {
			return Unknown(e, id, now, "cell-too-large")
		}
		first.Evidence.Cells = cells
	}
	if e.Mode == "Guarded" && !b.Policy.Reachable(step.Limits) {
		return Unknown(e, id, now, "unreachable-samples")
	}
	if !b.Snapshot.outcomes(ctx, step, existing, &first.Evidence) {
		return Unknown(e, id, now, "scenario-incomplete")
	}
	if step.Unassigned > 0 {
		first.forecast(ctx, e, b, existing, now)
	}
	first.describe(b)
	// The proof binds the entire group, including scenario outcomes and any
	// forecast. Hash it only after all evidence has been collected.
	first.Decision.Proof = model.Hash(first.Evidence)
	if ctx.Err() != nil {
		return Unknown(e, id, now, "planning-timeout")
	}
	return first
}

func (first *Result) forecast(ctx context.Context, e model.Evaluation, b Bundle, existing map[string]Budget, now time.Time) {
	deadline := min(e.Horizon, b.Until()-now.Unix())
	var times []int64
	for _, x := range b.Snapshot.Scenarios {
		if x.RecoverySec > 0 && len(x.DeratePermille) > 0 {
			times = append(times, x.RecoverySec)
		}
	}
	slices.Sort(times)
	b.Snapshot.Scenarios = slices.Clone(b.Snapshot.Scenarios)
	previous := first.Evidence.Unassigned
	for _, t := range slices.Compact(times) {
		steps := first.Decision.Steps
		last := steps[len(steps)-1]
		offset := max(t, last.Offset+b.Policy.HoldSec)
		if offset+b.Policy.HoldSec > deadline || len(steps) >= 32 || last.Unassigned == 0 || ctx.Err() != nil {
			return
		}
		changed := false
		for i, x := range b.Snapshot.Scenarios {
			if x.RecoverySec > 0 && x.RecoverySec <= offset && len(x.DeratePermille) > 0 {
				b.Snapshot.Scenarios[i].DeratePermille = map[string]int64{}
				changed = true
			}
		}
		if !changed {
			continue
		}
		next := allocate(ctx, e, first.Decision.PlanID, b, existing, now)
		if next.Decision.Verdict != "CANDIDATE" || next.Decision.Steps[0].Unassigned >= last.Unassigned {
			continue
		}
		// Forecasts must preserve every earlier commitment, including lower tiers.
		if slices.ContainsFunc(b.Policy.Classes, func(c Class) bool { return next.Evidence.Unassigned[c.Name] > previous[c.Name] }) {
			continue
		}
		prediction := next.Decision.Steps[0]
		prediction.Offset = offset
		prediction.Advance = "verified-recovery-and-new-plan"
		previous = next.Evidence.Unassigned
		first.Evidence.ForecastUnassigned = previous
		first.Decision.Steps = append(steps, prediction)
	}
}

func (b Bundle) queueBound(pool Pool, existing map[string]Budget) int64 {
	var delay int64
	for _, k := range pool.Resources {
		r := b.Snapshot.Resources[k]
		if r.Kind == "KV" || r.Backlog == 0 {
			continue
		}
		cap := r.Capacity
		for _, x := range b.Snapshot.Scenarios {
			if pct, ok := x.DeratePermille[k]; ok {
				cap = min(cap, r.Capacity*pct/1000)
			}
		}
		service := cap - r.Protected - r.Pending - existing[k].Used
		if service < r.Backlog {
			return model.MaxInt
		}
		delay += (r.Backlog*1000 + service - 1) / service
	}
	return delay
}
