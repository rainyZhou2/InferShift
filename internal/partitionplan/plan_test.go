package partitionplan

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func frozen(t *testing.T, n int) Input {
	t.Helper()
	b, e := testutil.Fixture(t)
	s := &b.Snapshot
	prototype := s.Pools[0]
	s.Pools = nil
	s.Graph = map[string][]string{"idc-a": {}, "shared": {}}
	s.Resources = map[string]planner.Resource{"shared": {Kind: "LINK", Capacity: int64(n) * 10, Partition: model.Hash("frozen")}}
	s.Sources = map[string]planner.Origin{}
	s.Baseline = model.Hash("baseline")
	b.Policy.Classes[0].Demand = int64(n) * 10
	b.Policy.Classes[0].RetryPermille = 0
	b.Policy.MaxRPS = int64(n) * 10
	s.UpstreamRPS = b.Policy.MaxRPS
	h := b.Calibration.Profiles["engine-1"]
	h.WireBytes = 1
	b.Calibration.Profiles["engine-1"] = h
	e.Demand = b.Policy.MaxRPS
	in := Input{Existing: map[string]planner.Budget{"policy/team/chat-prod": {}}, Shares: map[string]map[string]planner.Budget{"shared": {}}}
	for i := range n {
		pool := prototype
		pool.ID = fmt.Sprintf("p-%02d", i)
		pool.Ingress = fmt.Sprintf("in-%02d", i)
		pool.Prefix = map[string][]planner.Block{}
		pool.Resources = []string{"shared"}
		in.Existing["pool-rate/"+pool.ID] = planner.Budget{}
		in.Shares["shared"][pool.Ingress] = planner.Budget{Partition: model.Hash("frozen"), Share: 10}
		s.Sources[pool.ID] = planner.Origin{Cluster: pool.Ingress, Binding: model.Hash(pool.ID), Digest: model.Hash("receipt"), Generation: 1, Sequence: 2, Watermark: s.AsOf}
		s.Graph[pool.ID] = []string{pool.Ingress}
		s.Graph[pool.Ingress] = []string{}
		for _, kind := range []string{"PREFILL", "DECODE", "KV"} {
			k := pool.ID + "-" + strings.ToLower(kind)
			pool.Resources = append(pool.Resources, k)
			s.Resources[k] = planner.Resource{Kind: kind, Capacity: 1e12}
			s.Graph[k] = []string{pool.ID}
			in.Existing[k] = planner.Budget{}
		}
		s.Pools = append(s.Pools, pool)
	}
	b.Calibration.Binding = s.CalibrationBinding()
	in.Bundle = b
	in.Request = testutil.Bind(b, e)
	return in
}

func solve(ctx context.Context, in Input, workers int) Result {
	return Evaluate(ctx, in, time.Unix(in.Bundle.Snapshot.AsOf, 0), workers)
}

func TestDynamicTopologyAcross32Pools(t *testing.T) {
	in := frozen(t, 64)
	serial := solve(t.Context(), in, 1)
	parallel := solve(t.Context(), in, 8)
	if serial.Verdict != "CANDIDATE" || len(serial.Shards) != 64 || serial.Assigned["chat"] != 640 || serial.Charges["shared"] != 640 || serial.Unassigned["chat"] != 0 {
		t.Fatalf("verdict %s reason %s assignment %v", serial.Verdict, serial.Reason, serial.Assigned)
	}
	if model.Hash(serial) != model.Hash(parallel) {
		t.Fatal("worker count changed plan")
	}
}

func TestPriorityBudgetAndInterruptedConservation(t *testing.T) {
	in := frozen(t, 5)
	p := &in.Bundle.Policy
	premium := p.Classes[0]
	premium.Priority++
	premium.Demand, premium.Name = 7, "premium"
	other := premium
	other.Name, other.Session, other.Demand = "stopped", "external-effect", 4
	p.Classes[0].Demand = 39
	p.Classes = append(p.Classes, premium, other)
	p.MaxRPS = 21
	in.Existing["policy/team/chat-prod"] = planner.Budget{Ceiling: 20, Used: 3}
	in.Request = testutil.Bind(in.Bundle, in.Request)
	got := solve(t.Context(), in, 2)
	if got.Verdict != "CANDIDATE" || got.Assigned["premium"] != 7 || got.Assigned["chat"] != 10 || got.Unassigned["chat"] != 29 || got.Unassigned["stopped"] != 4 || got.Interrupted["stopped"] != 4 || got.Charges["shared"] != 17 {
		t.Fatal(got)
	}
}

func TestUnknownNeverEmitsPartialShard(t *testing.T) {
	for name, change := range map[string]func(*Input){
		"input-incomplete":            func(in *Input) { in.Bundle.Snapshot.Complete = false },
		"unknown-ledger":              func(in *Input) { delete(in.Existing, "p-01-kv") },
		"unknown-owner":               func(in *Input) { delete(in.Shares["shared"], "in-01") },
		"missing-topology":            func(in *Input) { delete(in.Bundle.Snapshot.Sources, "p-01") },
		"missing-dependency":          func(in *Input) { delete(in.Bundle.Snapshot.Graph, "in-01") },
		"negative":                    func(in *Input) { in.Existing["p-01-kv"] = planner.Budget{Used: -1} },
		"unknown-profile":             func(in *Input) { delete(in.Bundle.Calibration.Profiles, "engine-1") },
		"duplicate-owner":             func(in *Input) { in.Existing["shared"] = planner.Budget{} },
		"allocation-exceeds-physical": func(in *Input) { x := in.Shares["shared"]["in-01"]; x.Share++; in.Shares["shared"]["in-01"] = x },
		"mismatched-partition": func(in *Input) {
			x := in.Shares["shared"]["in-01"]
			x.Partition = model.Hash("changed")
			in.Shares["shared"]["in-01"] = x
		},
		"guarded": func(in *Input) { in.Request.Mode = "Guarded" },
		"no-automatic-split": func(in *Input) {
			x := in.Bundle.Snapshot.Resources["shared"]
			x.Partition = ""
			in.Bundle.Snapshot.Resources["shared"] = x
			delete(in.Shares, "shared")
			in.Existing["shared"] = planner.Budget{}
		},
	} {
		t.Run(name, func(t *testing.T) {
			in := frozen(t, 33)
			change(&in)
			in.Request = testutil.Bind(in.Bundle, in.Request)
			got := solve(t.Context(), in, 3)
			if got.Verdict != "UNKNOWN" || got.Reason == "" || len(got.Shards) > 0 || len(got.Assigned) > 0 || len(got.Charges) > 0 {
				t.Fatalf("failed open %s %s", got.Verdict, got.Reason)
			}
		})
	}
}

func TestSharedPhysicalCeilingAndFaultClosure(t *testing.T) {
	in := frozen(t, 8)
	s := &in.Bundle.Snapshot
	r := s.Resources["shared"]
	r.Partition = ""
	r.Capacity = 25
	r.Pending = 3
	s.Resources["shared"] = r
	delete(in.Shares, "shared")
	in.Existing["shared"] = planner.Budget{Ceiling: 24, Used: 7}
	in.Request = testutil.Bind(in.Bundle, in.Request)
	got := solve(t.Context(), in, 4)
	if len(got.Shards) != 1 || got.Assigned["chat"] != 15 || got.Unassigned["chat"] != 65 {
		t.Fatal(got)
	}
	s.Graph["shared"] = []string{"idc-a"}
	in.Request = testutil.Bind(in.Bundle, in.Request)
	got = solve(t.Context(), in, 4)
	if got.Verdict != "BLOCKED" || got.Unassigned["chat"] != 80 || len(got.Charges) != 0 {
		t.Fatal(got)
	}
}

func TestPartitionOwnerAndCancellation(t *testing.T) {
	in := frozen(t, 3)
	x := in.Shares["shared"]["in-00"]
	x.Used, x.Ceiling = 3, 9
	in.Shares["shared"]["in-00"] = x
	in.Bundle.Snapshot.Graph["in-01"] = []string{"idc-a"}
	in.Request = testutil.Bind(in.Bundle, in.Request)
	got := solve(t.Context(), in, 3)
	if got.Assigned["chat"] != 16 || got.Unassigned["chat"] != 14 {
		t.Fatal(got)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got := solve(ctx, in, 3); got.Verdict != "UNKNOWN" || len(got.Charges) > 0 {
		t.Fatal(got)
	}
	in.Request.Snapshot = model.Hash("drift")
	if got := solve(t.Context(), in, 3); got.Verdict != "UNKNOWN" {
		t.Fatal(got)
	}
}

func TestSharedDependencyFanoutHasGlobalBound(t *testing.T) {
	in := frozen(t, 128)
	s := &in.Bundle.Snapshot
	for i := range 8200 {
		id := fmt.Sprintf("ancestor-%05d", i)
		s.Graph[id] = []string{}
		s.Graph["shared"] = append(s.Graph["shared"], id)
	}
	in.Request = testutil.Bind(in.Bundle, in.Request)
	groups, reason := in.partition(t.Context(), time.Unix(s.AsOf, 0))
	if len(groups) != 0 || reason != "projection-limit" {
		t.Fatal("unbounded repeated projection", len(groups), reason)
	}
}
