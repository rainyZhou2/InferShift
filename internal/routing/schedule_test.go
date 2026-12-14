package routing

import (
	"infershift/internal/platform"
	"slices"
	"testing"
)

func sampleSchedule() (Policy, Query, []Node) {
	p := Policy{Version: 1, Strategy: "hybrid", TTFTms: 1000, TPOTms: 50, MaxKV: 90, QueueMS: 300, AllowPD: true, CrossRegion: true, CrossCloud: true, Sites: []Site{
		{Cluster: "east", Zone: "a", Cloud: "private", RTTms: 1, MicrosPerK: 100, TransferMS: 5},
		{Cluster: "west", Zone: "b", Cloud: "cloud", RTTms: 20, MicrosPerK: 25, TransferMS: 0},
	}}
	q := Query{RequestID: "q", Model: "chat", Version: "v1", Origin: "east", Input: 500, Output: 30, Mode: "unified", Prefix: "shared", Priority: 3}
	a := Node{Target: platform.Target{ID: "east", Zone: "a", Cluster: "east", Pool: "x", Model: "chat", Engine: "run", Version: "v1", Stage: "unified", GPUs: 2, MemoryMiB: 100, Ready: 1, Weight: 100, Revision: 1, Until: 110}, Active: 8, KV: 15, TTFTms: 40, TPOTms: 10, Predicted: 3, Forecast: true, Signal: Signal{At: 99, Tokens: 30, Prefix: "shared", PrefixTokens: 100}}
	b := a
	b.ID, b.Zone, b.Cluster, b.Pool = "west", "b", "west", "y"
	b.Active, b.KV, b.TTFTms, b.Predicted = 1, 70, 200, 12
	b.Signal = Signal{At: 99, Tokens: 90}
	return p, q, []Node{a, b}
}
func TestRankFeasiblePathsOnly(t *testing.T) {
	p, q, nodes := sampleSchedule()
	s := NewScheduler()
	for strategy, want := range map[string]string{"least-request": "west", "least-token": "east", "kv-aware": "east", "prefix": "east", "topology": "east", "slo": "east", "cost": "west", "priority": "east", "predictive": "east", "hybrid": "east"} {
		p.Strategy = strategy
		got := s.Schedule(p, q, nodes, 100)
		if got.Verdict != "CANDIDATE" || len(got.Paths) != 2 || got.Paths[0].Target != want {
			t.Errorf("%s: %+v", strategy, got)
		}
		slices.Reverse(nodes)
		if reversed := s.Schedule(p, q, nodes, 100); !slices.Equal(reversed.Paths, got.Paths) {
			t.Fatal("ordering dependence")
		}
	}
	p.Strategy = "cost"
	p.CrossCloud = false
	if got := s.Schedule(p, q, nodes, 100); len(got.Paths) != 1 || got.Paths[0].Target != "east" {
		t.Fatal(got)
	}
	p.CrossCloud, p.CrossRegion = true, false
	nodes[0].Until = 100
	if got := s.Schedule(p, q, nodes, 100); got.Verdict != "UNKNOWN" || len(got.Paths) != 0 {
		t.Fatal(got)
	}
	nodes[0].Until, nodes[0].KV = 110, 90
	if got := s.Schedule(p, q, nodes, 100); got.Verdict != "BLOCKED" {
		t.Fatal(got)
	}
	p.Strategy = "least-token"
	nodes[0].KV, nodes[0].Signal.At = 1, 0
	if got := s.Schedule(p, q, nodes, 100); got.Verdict != "UNKNOWN" {
		t.Fatal(got)
	}
}
func TestPDRequiresCompleteLocalPair(t *testing.T) {
	p, q, nodes := sampleSchedule()
	q.Mode = "split"
	nodes[0].Stage, nodes[1].Stage = "prefill", "decode"
	s := NewScheduler()
	if got := s.Schedule(p, q, nodes, 100); len(got.Paths) > 0 {
		t.Fatal(got)
	}
	d := nodes[0]
	d.Stage, d.ID = "decode", "decoder"
	got := s.Schedule(p, q, append(nodes, d), 100)
	if len(got.Paths) != 1 || got.Paths[0].Decode != "decoder" || got.Paths[0].TTFTms != 46 {
		t.Fatal(got)
	}
	d.Version = "v2"
	if got := s.Schedule(p, q, append(nodes, d), 100); len(got.Paths) > 0 {
		t.Fatal(got)
	}
}
