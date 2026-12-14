package planner_test

import (
	"maps"
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func TestAtomicManifestConservation(t *testing.T) {
	b, e := testutil.Fixture(t)
	b.Policy.Guarded = true
	b.Policy.Observer = "meter"
	b.Policy.Regional = map[string]string{"gw-b": "region-b", "gw-c": "region-c"}
	e.Mode = "Guarded"
	e.AtomicShards = true
	e = testutil.Bind(b, e)
	now := time.Unix(b.Snapshot.AsOf, 0)
	r := planner.Evaluate(t.Context(), e, "id", b, nil, now)
	if r.Decision.Verdict != "CANDIDATE" || len(r.Evidence.AtomicShards) != 2 || !model.Digest.MatchString(r.Decision.AtomicDigest) {
		t.Fatal(r.Decision)
	}
	if !r.Evidence.CheckAtomic(r.Decision) {
		t.Fatal("shard proof invalid")
	}
	totals := map[string]int64{}
	for _, shard := range r.Evidence.AtomicShards {
		for k, v := range shard.Charges {
			totals[k] += v
		}
	}
	if !maps.Equal(totals, r.Evidence.Charges) {
		t.Fatal(totals)
	}
	r.Evidence.AtomicShards[0].Charges["backbone"]++
	if r.Evidence.CheckAtomic(r.Decision) {
		t.Fatal("changed shard")
	}
	r = planner.EvaluateEligible(t.Context(), e, "id", b, nil, now, map[string]bool{"chat-b": true})
	if r.Decision.Verdict != "UNKNOWN" {
		t.Fatal("downgraded to one shard", r.Decision)
	}
	for _, mode := range []string{"Replay", "Advisory", "Shadow"} {
		e.Mode = mode
		if e.Valid() {
			t.Fatal("offline request accepted", mode)
		}
	}
}
