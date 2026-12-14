package planner_test

import (
	"context"
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func TestFailureCases(t *testing.T) {
	cases := []struct {
		name    string
		change  func(*planner.Bundle)
		verdict string
		admit   int64
	}{
		{"baseline", func(*planner.Bundle) {}, "CANDIDATE", 69},
		{"rank", func(b *planner.Bundle) { b.Snapshot.Scenarios[0].Failed = []string{"tp-b"} }, "CANDIDATE", 40},
		{"power", func(b *planner.Bundle) { b.Snapshot.Scenarios[0].Failed = []string{"power-b", "power-c"} }, "BLOCKED", 0},
		{"cache", func(b *planner.Bundle) { b.Snapshot.Scenarios[0].Failed = []string{"kv-b"} }, "CANDIDATE", 64},
		{"source", func(b *planner.Bundle) { b.Snapshot.SourceLost = true; b.Snapshot.ColdFallback = false }, "UNKNOWN", 0},
		{"fallback", func(b *planner.Bundle) { b.Snapshot.SourceLost = true }, "CANDIDATE", 64},
		{"adapter", func(b *planner.Bundle) { b.Policy.Classes[0].Adapter = "other" }, "BLOCKED", 0},
		{"unreachable", func(b *planner.Bundle) { b.Snapshot.Scenarios[0].Failed = []string{"wan"} }, "BLOCKED", 0},
		{"clock", func(b *planner.Bundle) { b.Snapshot.SkewMS = 900 }, "UNKNOWN", 0},
		{"unverified", func(b *planner.Bundle) { b.Snapshot.Pools[0].Canary = false }, "CANDIDATE", 40},
		{"cold-start", func(b *planner.Bundle) { b.Snapshot.Pools[1].Warm = false }, "CANDIDATE", 29},
		{"partial", func(b *planner.Bundle) { b.Snapshot.Complete = false }, "UNKNOWN", 0},
		{"missing-profile", func(b *planner.Bundle) { delete(b.Calibration.Profiles, "engine-1") }, "UNKNOWN", 0},
		{"interrupted", func(b *planner.Bundle) { b.Policy.Classes[0].Session = "external-effect" }, "BLOCKED", 0},
		{"cycle", func(b *planner.Bundle) { b.Snapshot.Graph["wan"] = []string{"backbone"} }, "UNKNOWN", 0},
		{"chain", func(b *planner.Bundle) {
			chain := b.Snapshot.Pools[0].Prefix["chat"]
			bad := chain[0]
			bad.Confirmed = false
			b.Snapshot.Pools[0].Prefix["chat"] = append([]planner.Block{bad}, chain...)
		}, "CANDIDATE", 64},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, e := testutil.Fixture(t)
			tc.change(&b)
			r := planner.Evaluate(t.Context(), testutil.Bind(b, e), "plan", b, nil, time.Unix(b.Snapshot.AsOf, 0))
			if r.Decision.Verdict != tc.verdict || r.Decision.Proof != model.Hash(r.Evidence) {
				t.Fatalf("%+v", r)
			}
			if tc.admit == 0 {
				if len(r.Decision.Steps) != 0 {
					t.Fatal("unsafe step")
				}
				return
			}
			var total int64
			for _, l := range r.Decision.Steps[0].Limits {
				total += l.RPS
			}
			if total != tc.admit || total+r.Decision.Steps[0].Unassigned != e.Demand {
				t.Fatal(total)
			}
		})
	}
}

func TestPriorityAndConservation(t *testing.T) {
	b, e := testutil.Fixture(t)
	a := b.Policy.Classes[0]
	a.Name = "premium"
	a.Priority++
	a.Demand = 30
	b.Policy.Classes[0].Demand = 70
	b.Policy.Classes = append(b.Policy.Classes, a)
	for pct := int64(0); pct <= 1000; pct += 10 {
		b.Snapshot.Scenarios[0].DeratePermille["backbone"] = pct
		r := planner.Evaluate(t.Context(), testutil.Bind(b, e), "plan", b, nil, time.Unix(b.Snapshot.AsOf, 0))
		if r.Decision.Verdict == "UNKNOWN" || r.Evidence.Charges["backbone"] > 1050000*pct {
			t.Fatal(pct, r)
		}
		for _, step := range r.Decision.Steps {
			if step.Limits[0].Class != "premium" {
				t.Fatal("priority")
			}
			for _, c := range b.Policy.Classes {
				total := r.Evidence.Unassigned[c.Name]
				if step.Offset > 0 {
					total = r.Evidence.ForecastUnassigned[c.Name]
				}
				for _, l := range step.Limits {
					if l.Class == c.Name {
						total += l.RPS
					}
				}
				if total != c.Demand {
					t.Fatal(total)
				}
			}
		}
	}
}

func TestDeadlineAndVersion(t *testing.T) {
	b, e := testutil.Fixture(t)
	now := time.Unix(b.Snapshot.AsOf, 0)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if planner.Evaluate(ctx, e, "plan", b, nil, now).Decision.Verdict != "UNKNOWN" {
		t.Fatal("timeout")
	}
	b.Snapshot.Complete = false
	if planner.Evaluate(t.Context(), e, "plan", b, nil, now).Decision.Reasons[0] != "version-mismatch" {
		t.Fatal("version")
	}
}

func TestConditionalRecovery(t *testing.T) {
	b, e := testutil.Fixture(t)
	b.Snapshot.Scenarios[0].DeratePermille["backbone"] = 500
	b.Snapshot.Scenarios[0].RetryPermille = 1000
	r := planner.Evaluate(t.Context(), testutil.Bind(b, e), "plan", b, nil, time.Unix(b.Snapshot.AsOf, 0))
	if len(r.Decision.Steps) != 2 ||
		r.Decision.Steps[1].Offset != 120 ||
		r.Evidence.Charges["backbone"] > 525000000 ||
		r.Evidence.Outcomes["outage"].RetryRejectedRPS == 0 {
		t.Fatal(r)
	}
}
