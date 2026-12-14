package planner_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func TestAtomicScale(t *testing.T) {
	now := time.Unix(1800000000, 0)
	b, e := testutil.ScaleBundle(t, now.Unix())
	// Managed routes must be charged cold even with a confirmed, live prefix.
	b.Snapshot.Pools[0].Prefix["chat"] = []planner.Block{{
		Cache: "m-pool-0000", Key: "engine-1", Confirmed: true, Tokens: 800, Until: b.Until(),
	}}
	e = testutil.Bind(b, e)
	evaluate := func() planner.Result {
		return planner.EvaluateEligible(t.Context(), e, "scale", b, nil, now, nil)
	}
	r := evaluate()
	d, proof := r.Decision, r.Evidence
	if d.Verdict != "CANDIDATE" || len(d.Steps) != 1 || !proof.CheckAtomic(d) {
		t.Fatal("invalid group", d.Verdict, d.Reasons)
	}
	step := d.Steps[0]
	if len(step.Limits) != 2000 || len(proof.AtomicShards) != 100 || step.Unassigned != 0 || proof.Unassigned["chat"] != 0 {
		t.Fatal("partial group", len(step.Limits), len(proof.AtomicShards), step.Unassigned)
	}
	for i, l := range step.Limits {
		if l.Pool != b.Snapshot.Pools[i].ID || l.RPS != 50 || l.Retry != 13 || l.InFlight != 267 || proof.Charges["p-"+l.Pool] != 252_000 {
			t.Fatal("incorrect cold charge", l, proof.Charges["p-"+l.Pool])
		}
	}
	for _, shard := range proof.AtomicShards {
		if len(shard.Routes) != 20 || shard.Charges["backbone"] != 15_120_000_000 || shard.Charges["policy/team/chat-prod"] != 1000 {
			t.Fatal("incorrect shard", shard.Ingress)
		}
	}
	if proof.Charges["backbone"] != 1_512_000_000_000 || proof.Charges["policy/team/chat-prod"] != 100_000 {
		t.Fatal("incorrect global charge")
	}
	for key, n := range proof.Charges {
		if n <= 0 || n+proof.Remaining[key] != proof.Capacity[key] {
			t.Fatal("capacity drift", key, n, proof.Remaining[key], proof.Capacity[key])
		}
	}
	if again := evaluate(); d.AtomicDigest != again.Decision.AtomicDigest || d.Proof != again.Decision.Proof || !slices.Equal(step.Limits, again.Decision.Steps[0].Limits) {
		t.Fatal("nondeterministic group")
	}
	e.AtomicShards = false
	if plain := evaluate(); plain.Decision.Verdict != "UNKNOWN" || len(plain.Decision.Steps) != 0 {
		t.Fatal("ordinary cell admitted an oversized group")
	}
	e.Mode = "Replay"
	if plain := evaluate(); plain.Decision.Verdict != "CANDIDATE" || len(plain.Decision.Steps[0].Limits) != 256 || plain.Decision.Steps[0].Unassigned != 87_200 {
		t.Fatal("ordinary replay lost its route bound", plain.Decision.Verdict, plain.Decision.Reasons)
	}
}

func TestAtomicScaleSources(t *testing.T) {
	now := time.Unix(1800000000, 0)
	b, e := testutil.ScaleBundle(t, now.Unix())
	b.Policy.AllowStatic = false
	b.Snapshot.Baseline = e.Snapshot
	b.Snapshot.Sources = map[string]planner.Origin{}
	for _, pool := range b.Snapshot.Pools {
		b.Snapshot.Sources[pool.ID] = planner.Origin{
			Cluster: pool.ID, Binding: model.Hash(pool.ID), Digest: model.Hash(pool),
			Generation: 1, Sequence: 1, Watermark: now.Unix(),
		}
	}
	b.Calibration.Binding = b.Snapshot.CalibrationBinding()
	e = testutil.Bind(b, e)
	r := planner.EvaluateEligible(t.Context(), e, "scale", b, nil, now, nil)
	if r.Decision.Verdict != "CANDIDATE" || len(r.Decision.Steps[0].Limits) != 2000 || !r.Evidence.CheckAtomic(r.Decision) {
		t.Fatal("invalid group with 2,000 sources", r.Decision.Verdict, r.Decision.Reasons)
	}
	end := "pool-1999"
	v := b.Snapshot.Sources[end]
	v.Binding = model.Hash("changed-hardware")
	b.Snapshot.Sources[end] = v
	if !b.Drifted() {
		t.Fatal("unbound source")
	}
	v.Watermark--
	b.Snapshot.Sources[end] = v
	if b.Validate() != "invalid-topology" {
		t.Fatal("stale source")
	}
	delete(b.Snapshot.Sources, end)
	if b.Validate() != "invalid-topology" {
		t.Fatal("missing source")
	}
}

func TestAtomicGroupCannotStopAtRouteLimit(t *testing.T) {
	now := time.Unix(1800000000, 0)
	b, e := testutil.BoundaryBundle(t, now.Unix())
	evaluate := func() model.Decision {
		return planner.Evaluate(t.Context(), testutil.Bind(b, e), "scale", b, nil, now).Decision
	}
	if d := evaluate(); d.Verdict != "CANDIDATE" || len(d.Steps[0].Limits) != 4096 || d.Steps[0].Unassigned != 0 {
		t.Fatal("rejected group at limit", d.Verdict, d.Reasons)
	}
	b.Policy.Classes[2].Demand++
	e.Demand++
	if d := evaluate(); d.Verdict != "UNKNOWN" || len(d.Steps) != 0 || d.AtomicDigest != "" || !slices.Equal(d.Reasons, []string{"atomic-shards-unavailable"}) {
		t.Fatal("published a truncated group", d.Verdict, d.Reasons)
	}
}

func TestAtomicSharedLinkPriorReservation(t *testing.T) {
	now := time.Unix(1800000000, 0)
	b, e := testutil.ScaleBundle(t, now.Unix())
	// The first half of the shared link has already been reserved by another plan.
	prior := map[string]planner.Budget{"backbone": {Ceiling: 1_512_000_000_000, Used: 756_000_000_000}}
	r := planner.EvaluateEligible(t.Context(), e, "scale", b, prior, now, nil)
	if !r.Evidence.CheckAtomic(r.Decision) || len(r.Evidence.AtomicShards) != 50 || r.Decision.Steps[0].Unassigned != 50_000 ||
		r.Evidence.Charges["backbone"] != 756_000_000_000 || r.Evidence.Remaining["backbone"] != 0 {
		t.Fatal("shared link reservation lost", r.Decision.Verdict, r.Decision.Reasons)
	}
}

func TestAtomicCellBoundaries(t *testing.T) {
	p := planner.Policy{Guarded: true, Observer: "observer", Regional: map[string]string{}}
	limits := make([]model.Limit, 4097)
	for i := range limits {
		l := model.Limit{Ingress: fmt.Sprintf("gw-%d", i/256), Pool: fmt.Sprintf("pool-%d", i/4), Class: fmt.Sprintf("c-%d", i%4), RPS: 1}
		p.Regional[l.Ingress] = "executor"
		limits[i] = l
	}
	if _, ok := p.AtomicCells(limits[:4096], 5121, 2000); !ok {
		t.Fatal("rejected full-size group")
	}
	if _, ok := p.AtomicCells(limits, 5126, 2000); ok {
		t.Fatal("exceeded group limit")
	}
	if _, ok := p.AtomicCells(limits[:4096], 5121, 2001); ok {
		t.Fatal("exceeded source limit")
	}
	if _, ok := p.Cells(limits[:16], 1, 0); !ok {
		t.Fatal("ordinary ingress rejected 16 routes")
	}
	limits[256].Ingress = limits[0].Ingress
	if _, ok := p.AtomicCells(limits[:4096], 5121, 2000); ok {
		t.Fatal("exceeded ingress limit")
	}
	if _, ok := p.Cells(limits[:17], 1, 0); ok {
		t.Fatal("ordinary ingress grew beyond 16")
	}
	if _, ok := p.Cells(limits[:2], 1, 33); ok {
		t.Fatal("ordinary cell grew beyond 32 sources")
	}
	limits[256] = limits[0]
	if _, ok := p.AtomicCells(limits[1:258], 10, 0); !ok {
		t.Fatal("rejected legal route order")
	}
	limits[256] = limits[1]
	if _, ok := p.AtomicCells(limits[1:258], 10, 0); ok {
		t.Fatal("duplicate route")
	}
	delete(p.Regional, limits[257].Ingress)
	if _, ok := p.AtomicCells(limits[256:258], 10, 0); ok {
		t.Fatal("missing executor")
	}
}

func BenchmarkEvaluateAtomic2000(b *testing.B) {
	now := time.Unix(1800000000, 0)
	fixture, req := testutil.ScaleBundle(b, now.Unix())
	b.ReportAllocs()
	for b.Loop() {
		r := planner.EvaluateEligible(b.Context(), req, "scale", fixture, nil, now, nil)
		if r.Decision.Verdict != "CANDIDATE" || len(r.Decision.Steps[0].Limits) != 2000 {
			b.Fatal(r.Decision.Verdict, r.Decision.Reasons)
		}
	}
}
