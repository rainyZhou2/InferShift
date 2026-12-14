package testutil

import (
	"fmt"
	"testing"

	"infershift/internal/model"
	"infershift/internal/planner"
)

// ScaleBundle models 100 managed ingresses with 20 pools each, all sharing
// one link. Each pool can serve 50 logical requests and 13 retries per second.
func ScaleBundle(t testing.TB, now int64) (planner.Bundle, model.Evaluation) {
	t.Helper()
	b, e := Fixture(t)
	e.Mode, e.AtomicShards, e.Demand, e.Horizon = "Guarded", true, 100_000, 3600
	p := &b.Policy
	p.Revision++
	p.Guarded, p.AllowStatic = true, true
	p.Observer, p.Upstream = "observer", "front"
	p.Regional = make(map[string]string, 100)
	p.AgeSec, p.HoldSec, p.MinSamples = e.Horizon, 90, 1
	p.MaxRPS, p.Classes[0].Demand = e.Demand, e.Demand

	s := &b.Snapshot
	s.Revision++
	s.AsOf, s.UpstreamRPS = now, e.Demand
	template := s.Pools[0]
	s.Pools = make([]planner.Pool, 0, 2000)
	s.Graph = map[string][]string{"idc-a": {}, "wan": {}, "backbone": {"wan"}}
	s.Resources = map[string]planner.Resource{"backbone": {Kind: "LINK", Capacity: 1_512_000_000_000}}
	for i := range 2000 {
		pool := template
		pool.ID, pool.Ingress = fmt.Sprintf("pool-%04d", i), fmt.Sprintf("gw-%03d", i/20)
		p.Regional[pool.Ingress] = "executor"
		pool.Prefix = map[string][]planner.Block{}
		pool.Resources = []string{"backbone", "p-" + pool.ID, "d-" + pool.ID, "m-" + pool.ID}
		s.Graph[pool.ID] = []string{}
		for _, key := range pool.Resources[1:] {
			s.Graph[key] = []string{pool.ID}
		}
		s.Resources[pool.Resources[1]] = planner.Resource{Kind: "PREFILL", Capacity: 252_000}
		s.Resources[pool.Resources[2]] = planner.Resource{Kind: "DECODE", Capacity: 10_080}
		s.Resources[pool.Resources[3]] = planner.Resource{Kind: "KV", Capacity: 32_040_000_000}
		s.Pools = append(s.Pools, pool)
	}
	b.Calibration.Revision++
	b.Calibration.Until = now + e.Horizon
	return b, Bind(b, e)
}

// BoundaryBundle fills all 16 ingresses to exactly 256 routes per ingress.
func BoundaryBundle(t testing.TB, at int64) (planner.Bundle, model.Evaluation) {
	t.Helper()
	b, e := ScaleBundle(t, at)
	// Each pool fits exactly one request for each of the three classes.
	// There are another 1,904 feasible routes after the first 4,096.
	for _, pool := range b.Snapshot.Pools {
		b.Snapshot.Resources["p-"+pool.ID] = planner.Resource{Kind: "PREFILL", Capacity: 4002}
		b.Snapshot.Resources["d-"+pool.ID] = planner.Resource{Kind: "DECODE", Capacity: 502}
	}
	c := b.Policy.Classes[0]
	c.Demand, c.RetryPermille, c.Priority, c.Output = 2000, 0, 3, 1
	b.Policy.Classes = []planner.Class{c}
	c.Name, c.Priority, c.Input, c.Output = "decode", 2, 1, 500
	b.Policy.Classes = append(b.Policy.Classes, c)
	c.Name, c.Priority, c.Demand, c.Output = "short", 1, 96, 1
	b.Policy.Classes = append(b.Policy.Classes, c)
	e.Demand = 4096

	b.Policy.Regional = map[string]string{}
	for i := range b.Snapshot.Pools {
		name := fmt.Sprintf("gw-%03d", i%16)
		b.Snapshot.Pools[i].Ingress = name
		b.Policy.Regional[name] = "executor"
	}
	return b, Bind(b, e)
}
