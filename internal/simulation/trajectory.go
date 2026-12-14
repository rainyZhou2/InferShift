package simulation

import (
	"slices"

	"infershift/internal/planner"
)

type trajectory struct {
	candidate *Candidate
	scenario  planner.Scenario
	check     *Validation
	stage     int
	installAt int64
	disabled  bool
}

func (e *engine) scenarioRun(c *Candidate, scenario planner.Scenario, v *Validation) {
	e.replay = &trajectory{candidate: c, scenario: scenario, stage: -1, installAt: -1}
	x := e.spec
	x.Faults = slices.Clone(x.Faults)
	for _, domain := range append(slices.Clone(c.request.Failed), scenario.Failed...) {
		if domain != x.Failure {
			x.Faults = append(x.Faults, Fault{domain, x.FailureSec, x.DownSec})
		}
	}
	e.events = x.schedule(e.b.Snapshot.Graph)
	for _, r := range e.routes {
		key := "pool-rate/" + r.pool.ID
		r.rate = max(0, min(r.rate, c.budget.Capacity[key])-c.budget.Previous[key])
	}
	for key, resource := range e.resources {
		if key != resource.id {
			resource.normal, resource.derated = resource.capacity, resource.capacity
			if pct, ok := scenario.DeratePermille[resource.id]; ok {
				resource.derated = min(resource.capacity, e.b.Snapshot.Resources[resource.id].Capacity*pct/1000)
			}
			continue
		}
		id := resource.id
		ceiling, committed := c.budget.Capacity[id], c.budget.Previous[id]
		physical := resource.capacity
		resource.normal = max(0, min(physical, ceiling)-committed)
		resource.derated = resource.normal
		if pct, ok := scenario.DeratePermille[id]; ok {
			raw := e.b.Snapshot.Resources[id].Capacity
			resource.derated = max(0, min(ceiling, physical-raw+raw*pct/1000)-committed)
		}
		resource.capacity = resource.normal
		resource.backlog = 0
	}
	if e.strategy != "candidate" {
		return
	}
	e.replay.check = v
	for i, step := range c.decision.Steps {
		stage := Stage{OffsetMS: (x.FailureSec + step.Offset) * 1000, Charges: c.budget.Charges[i], UnassignedRPS: step.Unassigned, Routes: []RouteUsage{}}
		for _, l := range step.Limits {
			if x.includes(l.Class) {
				stage.Routes = append(stage.Routes, RouteUsage{Limit: l})
			}
		}
		if len(x.Traffic) > 0 {
			stage.Groups = map[string]int64{}
		}
		v.Stages = append(v.Stages, stage)
	}
	if slices.ContainsFunc(e.b.Policy.Classes, func(c planner.Class) bool { return !x.includes(c.Name) }) {
		v.Gaps = append(v.Gaps, "other-traffic-classes")
	}
}

func (e *engine) updateStage(now int64) {
	t := e.replay
	if t == nil {
		return
	}
	failure := e.scenario.FailureSec * 1000
	if t.check != nil {
		if now >= (t.candidate.budget.Until-e.b.Snapshot.AsOf)*1000 {
			t.disabled = true
		} else if next := t.stage + 1; next < len(t.check.Stages) && now >= t.check.Stages[next].OffsetMS {
			t.disabled = true
			active := false
			for _, r := range e.routes {
				active = active || r.unprotected > 0
			}
			if !active {
				if t.installAt < 0 {
					t.installAt = now + e.spec.Candidate.PropagationMS
					if next > 0 || now > failure {
						t.installAt += e.spec.Candidate.DrainMS
					}
				}
				if now >= t.installAt {
					t.stage, t.disabled, t.installAt = next, false, -1
					s := &t.check.Stages[next]
					s.StartMS = now
					for _, r := range e.routes {
						r.limits = map[string]*RouteUsage{}
						for i := range s.Routes {
							l := &s.Routes[i]
							if l.Limit.Pool == r.pool.ID && l.Limit.Ingress == r.pool.Ingress {
								r.limits[l.Limit.Class] = l
							}
						}
					}
				}
			}
		}
	}
	derated := now >= failure && (t.scenario.RecoverySec == 0 || now < failure+t.scenario.RecoverySec*1000)
	for key, k := range e.resources {
		capacity := k.normal
		if derated {
			capacity = k.derated
		}
		if t.stage >= 0 && key == k.id {
			capacity = min(capacity, t.check.Stages[t.stage].Charges[k.id])
		}
		k.capacity = capacity
		k.available = min(k.available, capacity)
	}
}

func (l *RouteUsage) nextSlot(j *job, now, start int64) (int64, int64) {
	rate, earliest := l.Limit.RPS, l.nextStart
	if j.attempts > 0 {
		rate, earliest = l.Limit.Retry, l.nextRetry
	}
	// Resolve gateway pacing within this tick without carrying unused slots forward.
	return rate, max(earliest, max(start, j.AtMS, j.ready, now-tick+1)*1000)
}

func (r *route) permits(j *job, now int64, t *trajectory) bool {
	if j.protected || t == nil || t.check == nil {
		return true
	}
	if t.disabled {
		return false
	}
	if t.stage < 0 {
		return true
	}
	l := r.limits[j.class]
	if l == nil || l.running >= l.Limit.InFlight {
		return false
	}
	rate, at := l.nextSlot(j, now, t.check.Stages[t.stage].StartMS)
	return rate > 0 && at <= now*1000
}

func (e *engine) admitStage(j *job, now int64) {
	t := e.replay
	if t == nil || t.stage < 0 || t.disabled {
		return
	}
	s := &t.check.Stages[t.stage]
	j.stage = s
	if j.protected {
		return
	}
	l := j.limit
	l.running++
	s.Attempts++
	l.PeakInFlight = max(l.PeakInFlight, l.running)
	next := &l.nextStart
	if j.attempts > 1 {
		s.Retries++
		l.Retries++
		next = &l.nextRetry
	} else {
		l.Starts++
	}
	*next = j.slotUS + (1000000+j.slotRate-1)/j.slotRate
}

func (e *engine) violation(j *job, now int64, reason, resource string, actual, limit int64) {
	t := e.replay
	if t == nil || t.check == nil || t.check.First != nil && t.check.First.AtMS <= now || now < e.scenario.FailureSec*1000 {
		return
	}
	pool := j.lastPool
	if j.path != nil {
		pool = j.path.pool.ID
	}
	t.check.First = &Counterexample{Reason: reason, Resource: resource, AtMS: now, Sequence: j.sequence, ArrivalMS: j.AtMS, Actual: actual, Limit: limit, Pool: pool}
}

func (e *engine) scenarioRetry(j *job, now int64) bool {
	if e.replay == nil || j.attempts != 1 || j.generated > 0 || now < e.scenario.FailureSec*1000 {
		return false
	}
	n := e.replay.scenario.RetryPermille
	return j.sequence*n/1000 > (j.sequence-1)*n/1000
}

func (v *Validation) finish(x Experiment, b planner.Bundle, c *Candidate) {
	if slices.ContainsFunc(v.Stages, func(s Stage) bool {
		if len(x.Traffic) > 0 {
			for _, class := range b.Policy.Classes {
				if min(s.Groups[class.Name], s.Groups["protected/"+class.Name]) < b.Policy.MinSamples {
					return true
				}
			}
		}
		return s.Delivered < b.Policy.MinSamples
	}) {
		v.Gaps = append(v.Gaps, "insufficient-samples")
	}
	for _, s := range v.Stages {
		if s.Attempts == 0 {
			v.Gaps = append(v.Gaps, "stage-unobserved")
			break
		}
	}
	if x.Seconds > c.budget.Until-b.Snapshot.AsOf {
		v.Gaps = append(v.Gaps, "expired-plan")
	}
	switch {
	case v.First != nil:
		v.State = "VIOLATION"
	case len(v.Gaps) > 0:
		v.State = "UNKNOWN"
	default:
		v.State = "OBSERVED"
	}
}
