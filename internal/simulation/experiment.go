package simulation

import (
	"context"
	"maps"
	"math/rand/v2"
	"slices"

	"infershift/internal/model"
	"infershift/internal/planner"
)

type Experiment struct {
	Contexts []ContextCost `json:",omitempty"`
	Traffic  []Traffic     `json:",omitempty"`
	Scenario
	Candidate             *ReplayRequest `json:",omitempty"`
	MeasurementSource     string         `json:",omitempty"`
	Workload              string
	Strategies            []string
	MaxBatch, BatchTokens int64
	Hardware              []Hardware
	Faults                []Fault
	Measurements          []Measurement
}

type Hardware struct {
	Performance                                      *Surface `json:",omitempty"`
	Split                                            *Split   `json:",omitempty"`
	Pool, GPU                                        string
	GPUs, MemoryMiB, ParametersM, WeightBits, TP, PP int64
	KVBytesPerToken, PageTokens, RTTMS, LinkMBps     int64
}
type Fault struct {
	Domain            string
	StartSec, DownSec int64
}

type Comparison struct {
	State, Reason                           string       `json:",omitempty"`
	Validation                              []Validation `json:",omitempty"`
	Version, TraceHash, Policy, Calibration string
	Fits                                    []Fit
	Runs                                    []Outcome
}

type Outcome struct {
	Strategy string
	Metrics
}

func (h Hardware) valid() bool {
	return model.ID.MatchString(h.GPU) &&
		h.GPUs >= 1 && h.GPUs <= 4096 &&
		h.MemoryMiB > 0 && h.MemoryMiB <= 1e6 && h.ParametersM >= 1 && h.ParametersM <= 1e7 &&
		slices.Contains([]int64{2, 3, 4, 8, 16, 32}, h.WeightBits) &&
		h.TP >= 1 && h.TP <= 256 && h.PP >= 1 && h.PP <= 256 &&
		h.GPUs%(h.TP*h.PP) == 0 &&
		(h.Split == nil || (h.Split.PrefillGPUs > 0 && h.Split.PrefillGPUs < h.GPUs && h.Split.PrefillGPUs%(h.TP*h.PP) == 0 && h.Split.HandoffMS > 0 && h.Split.HandoffMS <= 60000)) &&
		h.KVBytesPerToken >= 1 && h.KVBytesPerToken <= 1e7 && h.PageTokens >= 1 && h.PageTokens <= 4096 &&
		h.RTTMS >= 0 && h.RTTMS <= 60000 && h.LinkMBps > 0 && h.LinkMBps <= 1e7
}

func (e *engine) preferred(j *job, r, best *route, now int64) bool {
	switch e.strategy {
	case "affinity":
		v, w := e.prompt(j, r, now), e.prompt(j, best, now)
		if v != w {
			return v < w
		}
	case "round-robin":
		n := len(e.routes)
		return (r.rank+n-e.cursor)%n < (best.rank+n-e.cursor)%n
	}
	return r.running < best.running
}

func (e *engine) apply(lost map[string]bool) {
	// A repaired cache has no new evidence that the frozen prefix still exists.
	maps.Copy(e.evicted, lost)
	e.failed = len(lost) > 0
	for _, k := range e.resources {
		k.affected = lost[k.id]
	}
	for _, r := range e.routes {
		r.affected = lost[r.pool.ID]
		for _, k := range r.resources {
			r.affected = r.affected || k.affected
		}
		if r.affected {
			r.cache = cache{}
		}
	}
}

func (x Experiment) schedule(g map[string][]string) map[int64]map[string]bool {
	faults := append(slices.Clone(x.Faults), Fault{x.Failure, x.FailureSec, x.DownSec})
	events := map[int64]map[string]bool{0: nil}
	for _, f := range faults {
		events[f.StartSec*1000] = nil
		events[(f.StartSec+f.DownSec)*1000] = nil
	}
	for now := range events {
		var failed []string
		for _, f := range faults {
			if now >= f.StartSec*1000 && now < (f.StartSec+f.DownSec)*1000 {
				failed = append(failed, f.Domain)
			}
		}
		events[now] = planner.FailureClosure(g, failed)
	}
	return events
}

func (x Experiment) validate(b planner.Bundle) error {
	invalid := model.Fail(400, "invalid-experiment")
	if !x.validCosts() || len(x.Strategies) == 0 || len(x.Strategies) > 4 || x.MaxBatch < 1 || x.MaxBatch > 20000 || x.BatchTokens < 1 || x.BatchTokens > 1e7 || len(x.Hardware) > 128 || len(x.Faults) > 16 || len(x.Measurements) > 1024 {
		return invalid
	}
	if !slices.Contains([]string{"steady", "long-tail", "burst", "ramp", "trace"}, x.Workload) || (x.Workload == "trace") != (len(x.Trace) > 0) {
		return invalid
	}
	for i, v := range x.Strategies {
		if !slices.Contains([]string{"queue", "cold", "affinity", "round-robin"}, v) || slices.Contains(x.Strategies[:i], v) {
			return invalid
		}
	}
	seen := map[string]bool{}
	for _, h := range x.Hardware {
		if !h.valid() || seen[h.Pool] || !slices.ContainsFunc(b.Snapshot.Pools, func(p planner.Pool) bool { return p.ID == h.Pool }) {
			return model.Fail(400, "invalid-hardware")
		}
		seen[h.Pool] = true
	}
	for _, f := range x.Faults {
		if _, ok := b.Snapshot.Graph[f.Domain]; !ok || f.StartSec < 0 || f.StartSec >= x.Seconds || f.DownSec < 1 || f.DownSec > 180 {
			return invalid
		}
	}
	return nil
}

func (x Experiment) arrivals(b planner.Bundle) (planner.Class, []Arrival, error) {
	if err := x.validate(b); err != nil {
		return planner.Class{}, nil, err
	}
	class, arrivals, err := prepare(b, x.Scenario)
	if err != nil {
		return class, nil, err
	}
	rng := rand.New(rand.NewPCG(uint64(x.Seed), 83))
	for i, a := range arrivals {
		switch x.Workload {
		case "burst":
			arrivals[i].AtMS = (a.AtMS/5000)*5000 + (a.AtMS%5000)/5
		case "long-tail":
			if rng.IntN(10) != 0 {
				arrivals[i].Input = 1 + rng.Int64N(max(1, class.Input/4))
				arrivals[i].Output = 1 + rng.Int64N(max(1, class.Output/4))
			}
		case "ramp":
			span := 1000 * x.Seconds
			arrivals[i].AtMS = span - 1 - (span-1-a.AtMS)*(span-1-a.AtMS)/span
		}
	}
	return class, arrivals, nil
}

func (x Experiment) Validate(b planner.Bundle) error {
	class, base, err := x.arrivals(b)
	if err != nil {
		return err
	}
	all, _, err := x.mergeTraffic(b, class, base)
	if err != nil {
		return err
	}
	for _, h := range x.Hardware {
		if !h.covers(x, all) {
			return model.Fail(422, "outside-performance-surface")
		}
	}
	_, err = x.fit(b)
	return err
}

func Compare(ctx context.Context, b planner.Bundle, x Experiment, progress func(int) error) (Comparison, error) {
	if x.Candidate != nil {
		return Comparison{}, model.Fail(409, "candidate-evidence-required")
	}
	return compare(ctx, b, x, nil, progress)
}

func compare(ctx context.Context, b planner.Bundle, x Experiment, c *Candidate, progress func(int) error) (Comparison, error) {
	class, arrivals, err := x.arrivals(b)
	if err != nil {
		return Comparison{}, err
	}
	arrivals, labels, err := x.mergeTraffic(b, class, arrivals)
	if err != nil {
		return Comparison{}, err
	}
	for _, h := range x.Hardware {
		if !h.covers(x, arrivals) {
			return Comparison{}, model.Fail(422, "outside-performance-surface")
		}
	}
	fits, err := x.fit(b)
	if err != nil {
		return Comparison{}, err
	}
	report := Comparison{Version: "batch-10ms-v3", TraceHash: model.Hash(arrivals), Policy: model.Hash(b.Policy), Calibration: model.Hash(b.Calibration), Fits: fits}
	if len(x.Contexts) > 0 {
		report.TraceHash = model.Hash([]any{arrivals, x.Contexts})
	}
	if len(x.Contexts) > 0 || slices.ContainsFunc(x.Hardware, func(h Hardware) bool { return h.Performance != nil }) {
		report.Version = "surface-10ms-v1"
	}
	if len(labels) > 0 {
		report.TraceHash = model.Hash([]any{x.Class, arrivals, x.Traffic})
	}
	if c == nil && needsShare(b) {
		report.State, report.Reason, report.Runs = "UNKNOWN", "partition-unavailable", []Outcome{}
		return report, nil
	}
	b.Calibration = AdjustedCalibration(b.Calibration, fits)
	strategies := x.Strategies
	scenarios := []planner.Scenario{{}}
	if c != nil {
		strategies = []string{"queue", "cold", "candidate"}
		scenarios = b.Snapshot.Scenarios
	}
	events := x.schedule(b.Snapshot.Graph)
	for n, scenario := range scenarios {
		v := Validation{Scenario: scenario.Name, Gaps: []string{}}
		for i, strategy := range strategies {
			if err := ctx.Err(); err != nil {
				return Comparison{}, err
			}
			e := newEngine(b, class, x.Scenario, strategy == "cold", x.Traffic...)
			e.labels = labels
			if len(e.routes) == 0 || len(e.routes) > 128 {
				return Comparison{}, model.Fail(422, "no-calibrated-route")
			}
			e.spec, e.strategy, e.events = x, strategy, events
			if c != nil {
				e.scenarioRun(c, scenario, &v)
			}
			for _, h := range x.Hardware {
				for _, r := range e.routes {
					if r.pool.ID == h.Pool {
						r.configure(h)
					}
				}
			}
			m, err := e.play(ctx, arrivals)
			if err != nil {
				return Comparison{}, err
			}
			if c == nil && m.Delivered == 0 {
				report.State, report.Reason = "UNKNOWN", "insufficient-samples"
			}
			if n == 0 {
				report.Runs = append(report.Runs, Outcome{strategy, m})
			}
			switch strategy {
			case "queue":
				v.Baseline = m.summary()
			case "cold":
				v.Cold = m.summary()
			case "candidate":
				v.Candidate = m.summary()
			}
			if progress != nil {
				if err := progress(n*len(strategies) + i + 1); err != nil {
					return Comparison{}, err
				}
			}
		}
		if c != nil {
			for _, fit := range fits {
				if fit.Status != "VALIDATED" {
					v.Gaps = append(v.Gaps, "calibration-unverified")
					break
				}
			}
			v.finish(x, b, c)
			report.Validation = append(report.Validation, v)
		}
	}
	return report, nil
}
