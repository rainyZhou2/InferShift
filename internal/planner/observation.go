package planner

import "infershift/internal/model"

type ObservedLoad struct {
	Class                              string
	Samples, Good, MaxInput, MaxOutput int64
}

type ShadowDelta struct {
	Class                               string
	Observed, Joint, Planned, Uncovered int64
}
type ShadowEvidence struct {
	Comparison                 []ShadowDelta `json:",omitempty"`
	Cluster, SourceDigest      string
	Generation, End, Watermark int64
	Classes                    []ObservedLoad
}

func (p Policy) Covers(rows []ObservedLoad) bool {
	if len(rows) != len(p.Classes) {
		return false
	}
	classes := map[string]Class{}
	for _, c := range p.Classes {
		classes[c.Name] = c
	}
	var total int64
	for _, m := range rows {
		c, ok := classes[m.Class]
		if !ok || m.Samples < 1 || m.Samples > c.Demand*WindowSec || m.Good < 0 || m.Good > m.Samples || m.MaxInput < 1 || m.MaxInput > c.Input || m.MaxOutput < 1 || m.MaxOutput > c.Output {
			return false
		}
		total += m.Samples
		delete(classes, m.Class)
	}
	return total >= p.MinSamples
}

func (r *Result) AttachShadow(e ShadowEvidence) {
	if len(r.Decision.Steps) > 0 {
		assigned := map[string]int64{}
		for _, l := range r.Decision.Steps[0].Limits {
			assigned[l.Class] += l.RPS * WindowSec
		}
		for _, v := range e.Classes {
			e.Comparison = append(e.Comparison, ShadowDelta{v.Class, v.Samples, v.Good, assigned[v.Class], max(0, v.Samples-assigned[v.Class])})
		}
	}
	r.Evidence.Shadow = &e
	r.Decision.Proof = model.Hash(r.Evidence)
}
