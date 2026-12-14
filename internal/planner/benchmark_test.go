package planner_test

import (
	"fmt"
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func BenchmarkEvaluate128(b *testing.B) {
	fixture, req := testutil.Fixture(b)
	s := &fixture.Snapshot
	first := s.Pools[0]
	s.Pools = nil
	for i := range 128 {
		p := first
		p.ID = fmt.Sprintf("pool-%03d", i)
		p.Ingress = fmt.Sprintf("ingress-%03d", i)
		s.Graph[p.ID] = []string{"power-b"}
		p.Resources = []string{"backbone"}
		for _, name := range first.Resources[1:] {
			k := p.ID + "-" + name
			s.Graph[k] = []string{p.ID}
			s.Resources[k] = s.Resources[name]
			p.Resources = append(p.Resources, k)
		}
		s.Pools = append(s.Pools, p)
	}
	link := s.Resources["backbone"]
	link.Capacity *= 128
	s.Resources["backbone"] = link
	fixture.Policy.MaxRPS = 10000
	fixture.Policy.Classes[0].Demand = 10000
	req.Demand = 10000
	req = testutil.Bind(fixture, req)
	now := time.Unix(s.AsOf, 0)
	b.ReportAllocs()
	for b.Loop() {
		r := planner.Evaluate(b.Context(), req, "bench", fixture, map[string]planner.Budget{}, now)
		if r.Decision.Verdict != "CANDIDATE" || len(r.Decision.Steps[0].Limits) != 128 || model.Hash(r.Evidence) != r.Decision.Proof {
			b.Fatal(r.Decision.Reasons)
		}
	}
}
