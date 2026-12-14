package simulation

import (
	"cmp"
	"math"
	"slices"

	"infershift/internal/model"
	"infershift/internal/planner"
)

type Traffic struct {
	Class     string
	Protected bool
	Trace     []Arrival
}

type flow struct {
	class     string
	protected bool
	priority  int64
}

func (f flow) group() string {
	if f.protected {
		return "protected/" + f.class
	}
	return f.class
}

type GroupStats struct {
	Logical, Delivered, Good, LowPPM, HighPPM int64
}

func (g *GroupStats) bounds() {
	if g.Logical == 0 {
		return
	}
	n := float64(g.Logical)
	p := float64(g.Good) / n
	const z = 1.96
	center := (p + z*z/(2*n)) / (1 + z*z/n)
	radius := z * math.Sqrt(p*(1-p)/n+z*z/(4*n*n)) / (1 + z*z/n)
	g.LowPPM = max(0, int64(math.Floor((center-radius)*1e6)))
	g.HighPPM = min(1000000, int64(math.Ceil((center+radius)*1e6)))
}

type arrivalFlow struct {
	Arrival
	flow
}

func (x Experiment) includes(name string) bool {
	return x.Class == name || slices.ContainsFunc(x.Traffic, func(t Traffic) bool { return !t.Protected && t.Class == name })
}

func (x Experiment) mergeTraffic(b planner.Bundle, primary planner.Class, base []Arrival) ([]Arrival, []flow, error) {
	if len(x.Traffic) == 0 {
		return base, nil, nil
	}
	if len(x.Traffic) > 127 {
		return nil, nil, model.Fail(400, "invalid-traffic")
	}
	groups := map[string]bool{primary.Name: true}
	merged := make([]arrivalFlow, 0, len(base))
	for _, a := range base {
		merged = append(merged, arrivalFlow{a, flow{x.Class, false, primary.Priority}})
	}
	for _, extra := range x.Traffic {
		label := flow{class: extra.Class, protected: extra.Protected}
		if groups[label.group()] || len(extra.Trace) == 0 || len(extra.Trace)+len(merged) > 20000 {
			return nil, nil, model.Fail(400, "invalid-traffic")
		}
		groups[label.group()] = true
		scenario := x.Scenario
		scenario.Class, scenario.Trace = extra.Class, extra.Trace
		class, rows, err := prepare(b, scenario)
		if err != nil {
			return nil, nil, err
		}
		label.priority = class.Priority
		for _, a := range rows {
			merged = append(merged, arrivalFlow{a, label})
		}
	}
	slices.SortStableFunc(merged, func(a, b arrivalFlow) int {
		if a.AtMS != b.AtMS {
			return cmp.Compare(a.AtMS, b.AtMS)
		}
		if a.protected != b.protected {
			if a.protected {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(b.priority, a.priority), cmp.Compare(a.class, b.class))
	})
	rows := make([]Arrival, len(merged))
	labels := make([]flow, len(merged))
	for i, a := range merged {
		rows[i], labels[i] = a.Arrival, a.flow
	}
	return rows, labels, nil
}

func (r *route) lane(j *job) []*resource {
	if j.protected {
		return r.protected
	}
	return r.resources
}

func (e *engine) newJob(a Arrival, index int) *job {
	j := &job{Arrival: a, sequence: int64(index + 1), flow: flow{class: e.class.Name}}
	if len(e.spec.Contexts) > 0 {
		j.cost = e.spec.Contexts[index]
	}
	if len(e.labels) > 0 {
		j.flow = e.labels[index]
		group := j.group()
		if e.m.Groups[group] == nil {
			e.m.Groups[group] = &GroupStats{}
		}
		e.m.Groups[group].Logical++
	}
	return j
}
