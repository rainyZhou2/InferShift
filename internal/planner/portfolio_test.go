package planner_test

import (
	"os"
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func TestRecoveryReplayExample(t *testing.T) {
	var b planner.Bundle
	var e model.Evaluation
	for name, dst := range map[string]any{"bundle": &b, "evaluation": &e} {
		data, err := os.ReadFile("../../examples/control/recovery/" + name + ".json")
		if err != nil {
			t.Fatal(err)
		}
		if err := model.Decode(data, dst); err != nil {
			t.Fatal(err)
		}
	}
	if !b.Binds(e) || e.Mode != "Replay" {
		t.Fatal("unbound replay")
	}
	run := func() planner.Result {
		return planner.Evaluate(t.Context(), e, "replay", b, nil, time.Unix(b.Snapshot.AsOf, 0))
	}
	r := run()
	if r.Decision.Verdict != "CANDIDATE" || len(r.Decision.Steps) != 3 || r.Evidence.Disposition["chat"] != (planner.Disposition{DeferredRPS: 21, LimitedRPS: 59, ReevaluateSec: 90}) || r.Evidence.Optimization == nil || r.Evidence.Optimization.SelectedRPS != 20 || model.Hash(r) != model.Hash(run()) {
		t.Fatal(r.Decision, r.Evidence.Disposition)
	}
}

func TestJointAllocationProtectsConstrainedClass(t *testing.T) {
	b, e := testutil.Fixture(t)
	b.Policy.Classes[0].Demand = 40
	limited := b.Policy.Classes[0]
	limited.Name = "zonal"
	limited.Demand = 24
	limited.Zones = []string{"idc-b"}
	b.Policy.Classes = append(b.Policy.Classes, limited)
	e.Demand = 64
	eval := func() planner.Result {
		return planner.Evaluate(t.Context(), testutil.Bind(b, e), "test", b, nil, time.Unix(b.Snapshot.AsOf, 0))
	}
	if r := eval(); r.Evidence.Unassigned["zonal"] != 24 {
		t.Fatal(r)
	}
	b.Policy.Objective = "capacity"
	r := eval()
	if r.Decision.Verdict != "CANDIDATE" || r.Decision.Steps[0].Unassigned != 0 || r.Evidence.Charges["backbone"] != 960000000 || r.Evidence.Optimization == nil || r.Evidence.Optimization.BaselineRPS != 40 || r.Evidence.Optimization.SelectedRPS != 64 {
		t.Fatalf("expected all 64 requests with 16 retries: %+v", r)
	}
	b.Policy.Classes[0].Priority = 2
	b.Policy.MaxRPS = 40
	if r := eval(); r.Evidence.Unassigned["chat"] != 0 || r.Evidence.Unassigned["zonal"] != 24 {
		t.Fatal("lower priority displaced protected class", r)
	}
}

func TestRecoveryStagesRespectHoldAndInputExpiry(t *testing.T) {
	b, e := testutil.Fixture(t)
	b.Snapshot.Scenarios[0].DeratePermille["backbone"] = 300
	b.Snapshot.Scenarios[0].RecoverySec = 90
	b.Policy.Classes[0].MaxWaitSec = 100
	b.Snapshot.Scenarios = append(b.Snapshot.Scenarios, planner.Scenario{Name: "slow", DeratePermille: map[string]int64{"backbone": 600}, RecoverySec: 180})
	eval := func() planner.Result {
		return planner.Evaluate(t.Context(), testutil.Bind(b, e), "test", b, nil, time.Unix(b.Snapshot.AsOf, 0))
	}
	r := eval()
	if len(r.Decision.Steps) != 3 || r.Decision.Steps[1].Offset != 90 || r.Decision.Steps[1].Unassigned != 59 || r.Decision.Steps[2].Unassigned != 31 {
		t.Fatal(r.Decision)
	}
	want := planner.Disposition{DeferredRPS: 21, LimitedRPS: 59, ReevaluateSec: 90}
	if d := r.Evidence.Disposition["chat"]; d != want || r.Decision.Proof != model.Hash(r.Evidence) {
		t.Fatalf("got disposition %+v, want %+v", d, want)
	}
	if _, err := b.ReplayBudget(t.Context(), testutil.Bind(b, e), r, "chat"); err != nil {
		t.Fatal(err)
	}
	r.Evidence.Disposition["chat"] = planner.Disposition{DeferredRPS: 80}
	r.Decision.Proof = model.Hash(r.Evidence)
	if _, err := b.ReplayBudget(t.Context(), testutil.Bind(b, e), r, "chat"); err == nil {
		t.Fatal("accepted fabricated deferral")
	}
	b.Calibration.Until = b.Snapshot.AsOf + 179
	if r := eval(); len(r.Decision.Steps) != 1 {
		t.Fatal("forecast outside calibration", r.Decision)
	}
	b.Policy.Classes[0].Session = "external-effect"
	if r := eval(); r.Decision.Verdict != "BLOCKED" || r.Evidence.Disposition["chat"] != (planner.Disposition{InterruptedRPS: 100}) {
		t.Fatal("non-replayable session deferred", r.Evidence.Disposition)
	}
}

func TestObjectiveRequiresPriceAndHonorsPreference(t *testing.T) {
	b, e := testutil.Fixture(t)
	b.Policy.Classes[0].Demand = 12
	e.Demand = 12
	eval := func() planner.Result {
		return planner.Evaluate(t.Context(), testutil.Bind(b, e), "test", b, nil, time.Unix(b.Snapshot.AsOf, 0))
	}
	b.Policy.Objective = "cost"
	if r := eval(); r.Decision.Verdict != "UNKNOWN" {
		t.Fatal("unknown price treated as free")
	}
	h := b.Calibration.Profiles["engine-1"]
	h.MicrosPerAttempt = 5
	b.Calibration.Profiles["engine-1"] = h
	h.MicrosPerAttempt, h.TTFTms = 1, 500
	b.Calibration.Profiles["cheap"] = h
	b.Snapshot.Pools[1].Key = "cheap"
	if r := eval(); r.Decision.Steps[0].Limits[0].Pool != "chat-c" || r.Evidence.Optimization.MicrosPerSec != 15 {
		t.Fatal(r)
	}
	b.Policy.Objective = "latency"
	if r := eval(); r.Decision.Steps[0].Limits[0].Pool != "chat-b" {
		t.Fatal(r)
	}
	b.Snapshot.Pools[1].Model = "alternate"
	b.Policy.Classes[0].Models = append(b.Policy.Classes[0].Models, "alternate")
	b.Policy.Classes[0].PreferredModel = "alternate"
	if r := eval(); r.Decision.Steps[0].Limits[0].Pool != "chat-c" {
		t.Fatal(r.Decision)
	}
	b.Snapshot.Pools[1].Healthy = false
	if r := eval(); r.Evidence.Disposition["chat"].AlternateRPS != 12 {
		t.Fatal(r.Evidence.Disposition)
	}
	b.Policy.Classes[0].PreferredModel = "unapproved"
	if r := eval(); r.Decision.Verdict != "UNKNOWN" {
		t.Fatal(r.Decision)
	}
}

func TestImpossibleForecastCannotIncreaseCapacity(t *testing.T) {
	for _, change := range []func(*planner.Bundle){
		func(b *planner.Bundle) {
			r := b.Snapshot.Resources["backbone"]
			r.Pending = -100000000
			b.Snapshot.Resources["backbone"] = r
		},
		func(b *planner.Bundle) {
			r := b.Snapshot.Resources["backbone"]
			r.Backlog = model.MaxInt + 1
			b.Snapshot.Resources["backbone"] = r
		},
		func(b *planner.Bundle) { b.Snapshot.Scenarios[0].RecoverySec = -1 },
		func(b *planner.Bundle) { b.Snapshot.Scenarios[0].RetryPermille = -1 },
		func(b *planner.Bundle) { b.Snapshot.Scenarios[0].DeratePermille["backbone"] = -1 },
		func(b *planner.Bundle) { b.Policy.Classes[0].Priority = -1 },
	} {
		b, e := testutil.Fixture(t)
		change(&b)
		r := planner.Evaluate(t.Context(), testutil.Bind(b, e), "invalid", b, nil, time.Unix(b.Snapshot.AsOf, 0))
		if r.Decision.Verdict != "UNKNOWN" || len(r.Decision.Steps) > 0 {
			t.Errorf("invalid input produced %s", r.Decision.Verdict)
		}
	}
}
