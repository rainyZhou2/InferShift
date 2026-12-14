package planner

import (
	"cmp"
	"context"
	"slices"
	"sort"
	"time"

	"infershift/internal/model"
)

type Budget struct {
	Partition     string `json:",omitempty"`
	Share         int64  `json:",omitempty"`
	Ceiling, Used int64
}

type PreviousPlan struct {
	ID, Digest, State string
	Version           int64
	Held              map[string]int64
	Ingresses         []string
}

type Evidence struct {
	Optimization                                          *Comparison            `json:",omitempty"`
	Disposition                                           map[string]Disposition `json:",omitempty"`
	AtomicShards                                          []AtomicShard          `json:",omitempty"`
	Cells                                                 map[string][]string    `json:",omitempty"`
	PoolSources                                           map[string]string      `json:",omitempty"`
	Previous                                              *PreviousPlan          `json:",omitempty"`
	Shadow                                                *ShadowEvidence        `json:",omitempty"`
	ForecastUnassigned                                    map[string]int64
	Outcomes                                              map[string]Outcome
	Seed                                                  int64
	Scenarios                                             []string
	Capacity, Charges, Remaining, Unassigned, Interrupted map[string]int64
	Excluded                                              map[string]string
	Config                                                map[string]string
}

type Result struct {
	Decision model.Decision
	Evidence Evidence
}

func Unknown(e model.Evaluation, id string, now time.Time, reason string) Result {
	r := initialResult(e, id, now, reason)
	r.Decision.Proof = model.Hash(r.Evidence)
	return r
}

func initialResult(e model.Evaluation, id string, now time.Time, reason string) Result {
	d := model.Decision{
		PlanID:      id,
		RequestID:   e.RequestID,
		Scope:       e.Scope,
		Mode:        e.Mode,
		Snapshot:    e.Snapshot,
		Policy:      e.Policy,
		Calibration: e.Calibration,
		Verdict:     "UNKNOWN",
		Until:       now.UTC().Format(time.RFC3339),
		Reasons:     []string{reason},
		Steps:       []model.Step{},
	}
	proof := Evidence{
		ForecastUnassigned: map[string]int64{},
		Outcomes:           map[string]Outcome{},
		Seed:               e.Seed,
		Scenarios:          []string{},
		Capacity:           map[string]int64{},
		Charges:            map[string]int64{},
		Remaining:          map[string]int64{},
		Unassigned:         map[string]int64{},
		Interrupted:        map[string]int64{},
		Excluded:           map[string]string{},
		Config:             map[string]string{},
	}
	return Result{d, proof}
}

func allocateOrdered(ctx context.Context, e model.Evaluation, id string, b Bundle, existing map[string]Budget, now time.Time, order ordering) Result {
	s, p := b.Snapshot, b.Policy
	r := initialResult(e, id, now, "no-feasible-route")
	d, proof := &r.Decision, &r.Evidence
	deadline := min(b.Until(), now.Unix()+e.Horizon)
	d.Until = time.Unix(deadline, 0).UTC().Format(time.RFC3339)
	domains := slices.Clone(e.Failed)
	for _, x := range s.Scenarios {
		proof.Scenarios = append(proof.Scenarios, x.Name)
		domains = append(domains, x.Failed...)
	}
	lost := FailureClosure(s.Graph, domains)
	keys := len(s.Resources) + len(s.Pools) + 1
	proof.Capacity = make(map[string]int64, keys)
	proof.Remaining = make(map[string]int64, keys)
	for k, v := range s.Resources {
		prior := existing[k]
		cap := s.Ceiling(k, lost[k], prior)
		if v.Partition != "" && v.Partition != prior.Partition {
			return Unknown(e, id, now, "partition-unavailable")
		}
		proof.Capacity[k] = cap
		proof.Remaining[k] = max(0, cap-existing[k].Used)
	}
	classes := slices.Clone(p.Classes)
	slices.SortFunc(classes, func(a, b Class) int {
		return cmp.Or(cmp.Compare(b.Priority, a.Priority), cmp.Compare(order.options[a.Name], order.options[b.Name]), cmp.Compare(a.Name, b.Name))
	})
	step := model.Step{Hold: p.HoldSec, Unassigned: e.Demand, Advance: "three-healthy-windows", Stop: "freeze-on-breach"}
	addBudget := func(key string, cap int64) {
		prior := existing[key]
		if prior.Used > 0 {
			cap = min(cap, prior.Ceiling)
		}
		proof.Capacity[key] = cap
		proof.Remaining[key] = max(0, cap-prior.Used)
	}
	policy := policyKey(b)
	addBudget(policy, p.MaxRPS)
	uncertain := false
	routes := make([]route, 0, len(s.Pools))
	for _, a := range classes {
		left := a.Demand
		if a.Session == "interrupted" || a.Session == "external-effect" {
			proof.Interrupted[a.Name] = left
			proof.Unassigned[a.Name] = left
			continue
		}
		routes = routes[:0]
		for _, pool := range s.Pools {
			if ctx.Err() != nil {
				return Unknown(e, id, now, "planning-timeout")
			}
			if lost[pool.ID] || !Eligible(pool, a) {
				proof.Excluded[pool.ID+"/"+a.Name] = "ineligible"
				continue
			}
			h, ok := b.Calibration.Profiles[pool.Key]
			if !ok || a.Input > h.MaxInput || a.Output > h.MaxOutput {
				uncertain = true
				proof.Excluded[pool.ID+"/"+a.Name] = "uncalibrated"
				continue
			}
			if h.TTFTms+b.queueBound(pool, existing) > p.TTFTms || a.Output > 1 && h.TPOTms > p.TPOTms {
				proof.Excluded[pool.ID+"/"+a.Name] = "slo"
				continue
			}
			candidate := newRoute(a, pool, h, s, lost, deadline)
			routes = append(routes, candidate)
			key := rateKey(pool.ID)
			if _, ok := proof.Capacity[key]; !ok {
				addBudget(key, h.MaxRPS-h.ErrorRPS)
			}
		}
		slices.SortFunc(routes, func(a, b route) int {
			return cmp.Or(order.compare(a, b), cmp.Compare(a.profile.WireBytes, b.profile.WireBytes), cmp.Compare(a.cold, b.cold), cmp.Compare(a.pool.ID, b.pool.ID))
		})
		for _, path := range routes {
			maxRPS := min(left, proof.Remaining[policy])
			if maxRPS <= 0 || !e.AtomicShards && len(step.Limits) == 256 {
				break
			}
			rate := rateKey(path.pool.ID)
			remaining := proof.Remaining[rate]
			fits := func(n int64) (string, bool) {
				load := path.load(n)
				if load.attempts > remaining {
					return "JOINT", false
				}
				for _, k := range path.pool.Resources {
					kind := s.Resources[k].Kind
					if proof.Remaining[k] < path.cost(load, kind) {
						return kind, false
					}
				}
				return "POLICY", true
			}
			n := int64(sort.Search(int(min(maxRPS, remaining)), func(i int) bool { _, ok := fits(int64(i + 1)); return !ok }))
			if n == 0 {
				reason, _ := fits(1)
				proof.Excluded[path.pool.ID+"/"+a.Name] = reason
				continue
			}
			if e.AtomicShards && len(step.Limits) >= MaxAtomicTargets {
				return Unknown(e, id, now, "atomic-shards-unavailable")
			}
			bottleneck, _ := fits(n + 1)
			load := path.load(n)
			l := path.limit(n, load, bottleneck)
			step.Limits = append(step.Limits, l)
			for _, k := range path.pool.Resources {
				v := path.cost(load, s.Resources[k].Kind)
				proof.Remaining[k] -= v
				proof.Charges[k] += v
			}
			proof.Config[l.Route()] = path.pool.Config
			proof.Remaining[rate] -= load.attempts
			proof.Charges[rate] += load.attempts
			proof.Remaining[policy] -= n
			proof.Charges[policy] += n
			left -= n
			step.Unassigned -= n
		}
		proof.Unassigned[a.Name] = left
	}
	if len(step.Limits) == 0 {
		if uncertain {
			d.Reasons = []string{"uncalibrated"}
		} else {
			d.Verdict = "BLOCKED"
		}
		d.Proof = model.Hash(proof)
	} else {
		if !verify(ctx, b, e, step, proof, existing, deadline) {
			return Unknown(e, id, now, "verification-failed")
		}
		d.Steps = []model.Step{step}
		d.Reasons = []string{}
		d.Verdict = "CANDIDATE"
	}
	if ctx.Err() != nil {
		return Unknown(e, id, now, "planning-timeout")
	}
	return r
}

func Eligible(pool Pool, a Class) bool {
	return pool.Healthy && pool.Warm && pool.Canary && slices.Contains(a.Models, pool.Model) && slices.Contains(a.Zones, pool.Zone) && a.Adapter == pool.Adapter
}

func (s Snapshot) Ceiling(k string, unavailable bool, prior Budget) int64 {
	v := s.Resources[k]
	if unavailable || v.Partition != "" && v.Partition != prior.Partition {
		return 0
	}
	cap := v.Capacity
	for _, x := range s.Scenarios {
		if pct, ok := x.DeratePermille[k]; ok {
			cap = min(cap, v.Capacity*pct/1000)
		}
	}
	cap = max(0, cap-v.Protected-v.Pending-v.Backlog)
	if prior.Partition != "" {
		cap = min(cap, prior.Share)
	}
	if prior.Used > 0 {
		cap = min(cap, prior.Ceiling)
	}
	return cap
}
