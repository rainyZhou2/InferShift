package simulation

import (
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func TestReplayShareAllStrategies(t *testing.T) {
	b, e := testutil.Fixture(t)
	b.Snapshot.Scenarios[0].RetryPermille = 0
	r := b.Snapshot.Resources["backbone"]
	r.Partition = model.Hash("cells")
	b.Snapshot.Resources["backbone"] = r
	b.Policy.MinSamples = 1
	e = testutil.Bind(b, e)
	prior := map[string]planner.Budget{"backbone": {Partition: r.Partition, Share: 24000000, Ceiling: 24000000}}
	x, result := replayFixture(t, b, e, prior)
	x.Workload = "trace"
	x.DeadlineMS = 1000
	for i := int64(0); i < 30; i++ {
		x.Trace = append(x.Trace, Arrival{i * 100, 100, 1, 0})
	}
	v := runReplay(t, b, e, x, result).Validation[0]
	n := planner.Evaluate(t.Context(), e, "other", b, nil, time.Unix(b.Snapshot.AsOf, 0))
	m := trial(t, b, x.Scenario).Predicted
	if n.Decision.Verdict != "UNKNOWN" || m.Delivered != 0 || v.Baseline.Delivered > 8 || v.Cold.Delivered > 8 || v.Candidate.Delivered > 8 {
		t.Fatalf("share exceeded or missing evidence ignored: %s, ordinary=%d, %+v", n.Decision.Verdict, m.Delivered, v)
	}
}
func TestCancelledIsNotEvidence(t *testing.T) {
	b, e := testutil.Fixture(t)
	b.Snapshot.Scenarios[0].RetryPermille = 0
	x, result := replayFixture(t, b, e, nil)
	x.Workload = "trace"
	x.Seconds = 15
	for i := int64(0); i < 100; i++ {
		x.Trace = append(x.Trace, Arrival{i*100 + 300, 100, 1, i*100 + 370})
	}
	v := runReplay(t, b, e, x, result).Validation[0]
	if v.State != "UNKNOWN" || v.Candidate.Cancelled != 100 || v.Candidate.Delivered != 0 || len(v.Gaps) == 0 {
		t.Fatalf("cancelled samples accepted: %+v", v)
	}
}
func TestDeadlinePrecedesLaterCancellation(t *testing.T) {
	b, e := testutil.Fixture(t)
	b.Snapshot.Scenarios[0].RetryPermille = 0
	x, result := replayFixture(t, b, e, nil)
	x.Workload = "trace"
	x.Seconds = 15
	x.DeadlineMS = 1000
	x.Trace = []Arrival{{301, 1000, 160, 1302}}
	for i := int64(0); i < 100; i++ {
		x.Trace = append(x.Trace, Arrival{i*100 + 1800, 1000, 1, 0})
	}
	v := runReplay(t, b, e, x, result).Validation[0]
	if v.State != "VIOLATION" || v.First == nil || v.First.Reason != "deadline" || v.First.AtMS != 1301 || v.Candidate.Cancelled != 0 {
		t.Fatalf("deadline masked: %+v", v)
	}
	x.Trace[0].CancelMS = 1300
	v = runReplay(t, b, e, x, result).Validation[0]
	if v.State != "OBSERVED" || v.Candidate.Cancelled != 1 {
		t.Fatalf("early cancellation ignored: %+v", v)
	}
}

func TestMixedTracePreservesProtectionAndSharedResources(t *testing.T) {
	b, request := testutil.Fixture(t)
	b.Policy.MinSamples = 1
	b.Snapshot.Scenarios[0].RetryPermille = 0
	other := b.Policy.Classes[0]
	other.Name = "batch"
	other.Demand = 10
	b.Policy.Classes[0].Demand = 10
	b.Policy.Classes = append(b.Policy.Classes, other)
	request.Demand = 20
	link := b.Snapshot.Resources["backbone"]
	link.Protected = 120000000
	b.Snapshot.Resources["backbone"] = link
	x, result := replayFixture(t, b, request, nil)
	x.Workload = "trace"
	x.Trace = []Arrival{{400, 100, 1, 0}}
	x.Traffic = []Traffic{{Class: "batch", Trace: []Arrival{{450, 100, 1, 0}}}, {Class: "chat", Protected: true, Trace: []Arrival{{500, 100, 1, 0}}}, {Class: "batch", Protected: true, Trace: []Arrival{{550, 100, 1, 0}}}}
	got := runReplay(t, b, request, x, result)
	v := got.Validation[0]
	if v.State != "OBSERVED" || v.Candidate.Delivered != 4 || v.Stages[0].Attempts != 2 || len(got.Runs[2].Groups) != 4 {
		t.Fatal(v, got.Runs[2])
	}
	x.Traffic[2].Trace = []Arrival{{550, 100, 1, 555}}
	got = runReplay(t, b, request, x, result)
	if got.Validation[0].State != "UNKNOWN" || got.Runs[2].Groups["protected/batch"].Delivered != 0 {
		t.Fatal(got.Validation)
	}
	x.Traffic = append(x.Traffic, x.Traffic[0])
	if err := x.Validate(b); err == nil {
		t.Fatal("duplicate group was accepted")
	}
}

func TestUnboundRunsWithoutDeliveryReportInsufficientCoverage(t *testing.T) {
	b, _ := testutil.Fixture(t)
	x := experiment(b)
	x.Workload = "trace"
	x.Trace = []Arrival{{AtMS: 50, Input: 10, Output: 1, CancelMS: 55}}
	comparison, err := Compare(t.Context(), b, x, nil)
	if err != nil || comparison.State != "UNKNOWN" || comparison.Reason != "insufficient-samples" {
		t.Fatal(comparison, err)
	}
	run := trial(t, b, x.Scenario)
	if run.State != "UNKNOWN" || run.Reason != "insufficient-samples" {
		t.Fatal(run)
	}
}
