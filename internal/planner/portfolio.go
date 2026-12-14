package planner

import (
	"cmp"
	"context"
	"slices"
	"time"

	"infershift/internal/model"
)

type Comparison struct {
	Objective                string
	BaselineRPS, SelectedRPS int64
	MicrosPerSec             int64 `json:",omitempty"`
}

type Disposition struct {
	LimitedRPS, DeferredRPS, InterruptedRPS, AlternateRPS, ReevaluateSec int64
}

// A deferred rate describes conditional headroom, never a reservation. Count
// increases once even when the same capacity appears in multiple forecasts.
func (r *Result) describe(b Bundle) {
	pools := make(map[string]string, len(b.Snapshot.Pools))
	for _, pool := range b.Snapshot.Pools {
		pools[pool.ID] = pool.Model
	}
	for _, class := range b.Policy.Classes {
		missing := r.Evidence.Unassigned[class.Name]
		if missing == 0 && class.PreferredModel == "" {
			continue
		}
		d := Disposition{InterruptedRPS: r.Evidence.Interrupted[class.Name]}
		for _, step := range r.Decision.Steps {
			if step.Offset > class.MaxWaitSec {
				break
			}
			var served int64
			for _, l := range step.Limits {
				if l.Class != class.Name {
					continue
				}
				served += l.RPS
				if step.Offset == 0 && class.PreferredModel != "" && class.PreferredModel != pools[l.Pool] {
					d.AlternateRPS += l.RPS
				}
			}
			if increase := served - (class.Demand - missing); increase > d.DeferredRPS {
				d.DeferredRPS, d.ReevaluateSec = increase, step.Offset
			}
		}
		d.LimitedRPS = missing - d.InterruptedRPS - d.DeferredRPS
		if d != (Disposition{}) {
			if r.Evidence.Disposition == nil {
				r.Evidence.Disposition = map[string]Disposition{}
			}
			r.Evidence.Disposition[class.Name] = d
		}
	}
}

type ordering struct {
	options, competition map[string]int
	objective            string
}

func (o ordering) compare(a, b route) int {
	if o.objective == "" {
		return 0
	}
	if preferred := a.class.PreferredModel; preferred != "" && (a.pool.Model == preferred) != (b.pool.Model == preferred) {
		if a.pool.Model == preferred {
			return -1
		}
		return 1
	}
	if c := cmp.Compare(o.competition[a.pool.ID], o.competition[b.pool.ID]); c != 0 {
		return c
	}
	switch o.objective {
	case "cost":
		return cmp.Compare(a.profile.MicrosPerAttempt, b.profile.MicrosPerAttempt)
	case "latency":
		return cmp.Compare(a.profile.TTFTms, b.profile.TTFTms)
	}
	return 0
}

type score struct {
	served                   []int64
	alternate, cost, latency int64
}

func (s score) improves(best score, objective string) bool {
	if c := slices.Compare(s.served, best.served); c != 0 {
		return c > 0
	}
	if s.alternate != best.alternate {
		return s.alternate < best.alternate
	}
	if objective == "cost" {
		return s.cost < best.cost
	}
	return objective == "latency" && s.latency < best.latency
}

// Compare only independently verified integer plans. A lower tier never
// compensates for lost throughput in a higher tier.
func allocate(ctx context.Context, e model.Evaluation, id string, b Bundle, existing map[string]Budget, now time.Time) Result {
	run := func(o ordering) Result { return allocateOrdered(ctx, e, id, b, existing, now, o) }
	best := run(ordering{})
	objective := b.Policy.Objective
	if objective == "" || best.Decision.Verdict != "CANDIDATE" {
		return best
	}
	base := e.Demand - best.Decision.Steps[0].Unassigned
	constrained := ordering{options: map[string]int{}, competition: map[string]int{}, objective: objective}
	pools := map[string]Pool{}
	for _, p := range b.Snapshot.Pools {
		pools[p.ID] = p
	}
	classes := map[string]Class{}
	var priorities []int64
	for _, c := range b.Policy.Classes {
		if ctx.Err() != nil {
			return Unknown(e, id, now, "planning-timeout")
		}
		classes[c.Name] = c
		priorities = append(priorities, c.Priority)
		if c.Session == "external-effect" || c.Session == "interrupted" {
			continue
		}
		for _, p := range b.Snapshot.Pools {
			switch best.Evidence.Excluded[p.ID+"/"+c.Name] {
			case "ineligible", "uncalibrated", "slo":
				continue
			default:
				constrained.options[c.Name]++
				constrained.competition[p.ID]++
			}
		}
	}
	slices.Sort(priorities)
	slices.Reverse(priorities)
	priorities = slices.Compact(priorities)
	rank := map[int64]int{}
	for i, k := range priorities {
		rank[k] = i
	}
	measure := func(r Result) score {
		s := score{served: make([]int64, len(priorities))}
		for _, l := range r.Decision.Steps[0].Limits {
			p, c := pools[l.Pool], classes[l.Class]
			h := b.Calibration.Profiles[p.Key]
			s.served[rank[c.Priority]] += l.RPS
			if c.PreferredModel != "" && p.Model != c.PreferredModel {
				s.alternate += l.RPS
			}
			if objective == "cost" {
				s.cost += (l.RPS + l.Retry) * h.MicrosPerAttempt
			}
			if objective == "latency" {
				s.latency += l.RPS * h.TTFTms
			}
		}
		return s
	}
	eligible := func(r Result) bool {
		if e.Mode != "Guarded" {
			return true
		}
		group := b.Policy.Cells
		if e.AtomicShards {
			group = b.Policy.AtomicCells
		}
		limits := r.Decision.Steps[0].Limits
		_, ok := group(limits, len(r.Evidence.Charges), len(b.Snapshot.Sources))
		return ok && b.Policy.Reachable(limits)
	}
	top := measure(best)
	orders := []ordering{constrained}
	if objective != "capacity" || len(b.Policy.Classes) > 1 {
		orders = append(orders, ordering{objective: objective})
	}
	for _, o := range orders {
		next := run(o)
		if ctx.Err() != nil {
			return Unknown(e, id, now, "planning-timeout")
		}
		if next.Decision.Verdict != "CANDIDATE" || !eligible(next) {
			continue
		}
		if s := measure(next); s.improves(top, objective) || !eligible(best) {
			best, top = next, s
		}
	}
	best.Evidence.Optimization = &Comparison{Objective: objective, BaselineRPS: base, SelectedRPS: e.Demand - best.Decision.Steps[0].Unassigned, MicrosPerSec: top.cost}
	return best
}
