package planner

import (
	"context"
	"maps"
	"slices"
	"time"

	"infershift/internal/model"
)

// ReplayBudget is derived from frozen evidence, never from the live ledger.
type ReplayBudget struct {
	Capacity map[string]int64
	Previous map[string]int64
	Charges  []map[string]int64
	Until    int64
}

func (p Policy) EffectivePool(pool Pool) Pool {
	if p.Regional[pool.Ingress] != "" {
		pool.Prefix = nil
	}
	return pool
}

func (b Bundle) ReplayBudget(ctx context.Context, e model.Evaluation, r Result, class string, additional ...string) (ReplayBudget, error) {
	d, p := r.Decision, r.Evidence
	invalid := model.Fail(409, "candidate-evidence-mismatch")
	deadline, err := time.Parse(time.RFC3339, d.Until)
	if err != nil || !b.Binds(e) || !e.Valid() || d.Verdict != "CANDIDATE" || d.RequestID != e.RequestID || d.Mode != e.Mode || d.Scope != e.Scope || d.Snapshot != e.Snapshot || d.Policy != e.Policy || d.Calibration != e.Calibration || d.Proof != model.Hash(p) || deadline.Unix() <= b.Snapshot.AsOf || deadline.Unix() > b.Until() {
		return ReplayBudget{}, invalid
	}
	out := ReplayBudget{Capacity: maps.Clone(p.Capacity), Until: deadline.Unix(), Previous: map[string]int64{}}
	prior := map[string]Budget{}
	for k, cap := range p.Capacity {
		remaining, ok := p.Remaining[k]
		if !ok || min(cap, remaining, p.Charges[k]) < 0 || cap > model.MaxInt || p.Charges[k] > cap || remaining > cap-p.Charges[k] {
			return ReplayBudget{}, invalid
		}
		if r := b.Snapshot.Resources[k]; r.Partition != "" {
			if n := cap - p.Charges[k] - remaining; n > 0 {
				out.Previous[k] = n
			}
			prior[k] = Budget{Partition: r.Partition, Share: cap, Ceiling: cap, Used: cap - p.Charges[k] - remaining}
			continue
		}
		if n := cap - p.Charges[k] - remaining; n > 0 {
			prior[k] = Budget{Used: n, Ceiling: cap}
			out.Previous[k] = n
		}
	}
	excluded := map[string]bool{}
	for _, pool := range b.Snapshot.Pools {
		excluded[pool.ID] = !slices.ContainsFunc(b.Policy.Classes, func(c Class) bool { return p.Excluded[pool.ID+"/"+c.Name] != "ineligible" })
	}
	start := time.Unix(max(b.Snapshot.AsOf, deadline.Unix()-e.Horizon), 0)
	checked := EvaluateEligible(ctx, e, d.PlanID, b, prior, start, excluded)
	if ctx.Err() != nil {
		return ReplayBudget{}, ctx.Err()
	}
	// Legacy proofs had no optional dispatch guidance.
	if (p.Disposition != nil || b.Policy.Objective != "" || slices.ContainsFunc(b.Policy.Classes, func(c Class) bool { return c.MaxWaitSec > 0 })) && !maps.Equal(checked.Evidence.Disposition, p.Disposition) || model.Hash(checked.Evidence.Optimization) != model.Hash(p.Optimization) {
		return ReplayBudget{}, invalid
	}
	if checked.Decision.Verdict != "CANDIDATE" || model.Hash(checked.Decision.Steps) != model.Hash(d.Steps) || !maps.Equal(checked.Evidence.Charges, p.Charges) || !maps.Equal(checked.Evidence.Config, p.Config) || !maps.Equal(checked.Evidence.Unassigned, p.Unassigned) || !slices.Equal(checked.Evidence.Scenarios, p.Scenarios) || !maps.Equal(checked.Evidence.Capacity, p.Capacity) || !maps.Equal(checked.Evidence.Remaining, p.Remaining) {
		return ReplayBudget{}, invalid
	}
	selected := map[string]Class{}
	for _, name := range append([]string{class}, additional...) {
		idx := slices.IndexFunc(b.Policy.Classes, func(c Class) bool { return c.Name == name })
		if idx < 0 {
			return ReplayBudget{}, invalid
		}
		selected[name] = b.Policy.Classes[idx]
	}
	lost := slices.Clone(e.Failed)
	for _, s := range b.Snapshot.Scenarios {
		lost = append(lost, s.Failed...)
	}
	failed := FailureClosure(b.Snapshot.Graph, lost)
	pools := map[string]Pool{}
	for _, pool := range b.Snapshot.Pools {
		pools[pool.ID] = b.Policy.EffectivePool(pool)
	}
	for _, step := range d.Steps {
		charges := map[string]int64{}
		for _, limit := range step.Limits {
			a, ok := selected[limit.Class]
			if !ok {
				continue
			}
			pool := pools[limit.Pool]
			path := newRoute(a, pool, b.Calibration.Profiles[pool.Key], b.Snapshot, failed, out.Until)
			load := path.load(limit.RPS)
			for _, k := range pool.Resources {
				charges[k] += path.cost(load, b.Snapshot.Resources[k].Kind)
			}
		}
		out.Charges = append(out.Charges, charges)
	}
	return out, nil
}
