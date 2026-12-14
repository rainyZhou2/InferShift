package simulation

import (
	"reflect"
	"testing"
	"time"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func replayFixture(t *testing.T, b planner.Bundle, request model.Evaluation, prior map[string]planner.Budget) (Experiment, planner.Result) {
	t.Helper()
	request = testutil.Bind(b, request)
	result := planner.Evaluate(t.Context(), request, "plan", b, prior, time.Unix(b.Snapshot.AsOf, 0))
	if result.Decision.Verdict != "CANDIDATE" {
		t.Fatal(result.Decision)
	}
	x := experiment(b)
	x.Strategies = []string{"queue", "cold"}
	x.Failure, x.FailureSec, x.DownSec = request.Failed[0], 0, 30
	x.Candidate = &ReplayRequest{PlanID: "plan", RequestID: request.RequestID, Digest: model.Hash(result.Decision), PropagationMS: 250, DrainMS: 100}
	return x, result
}

func runReplay(t *testing.T, b planner.Bundle, request model.Evaluation, x Experiment, result planner.Result) Comparison {
	t.Helper()
	candidate, err := BindCandidate(t.Context(), b, x, testutil.Bind(b, request), result)
	if err != nil {
		t.Fatal(err)
	}
	report, err := CompareCandidate(t.Context(), b, x, candidate, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, run := range report.Runs {
		if run.Logical != run.Delivered+run.Rejected+run.Timeout+run.Interrupted+run.Cancelled {
			t.Fatal(run)
		}
	}
	return report
}

func TestCandidateRetainsSharedCommitmentsAndSameTrace(t *testing.T) {
	b, request := testutil.Fixture(t)
	b.Snapshot.Scenarios[0].RetryPermille = 0
	b.Snapshot.Scenarios = append(b.Snapshot.Scenarios, planner.Scenario{Name: "secondary", Failed: []string{}, DeratePermille: map[string]int64{}, RetryPermille: 250})
	x, result := replayFixture(t, b, request, map[string]planner.Budget{"backbone": {Ceiling: 1050000000, Used: 990000000}})
	x.Workload = "trace"
	x.Trace = []Arrival{{0, 100, 1, 0}, {0, 100, 1, 0}, {0, 100, 1, 0}, {0, 100, 1, 0}, {0, 100, 1, 0}, {0, 100, 1, 0}}
	got := runReplay(t, b, request, x, result)
	if !reflect.DeepEqual(got, runReplay(t, b, request, x, result)) {
		t.Fatal("non-deterministic replay")
	}
	if len(got.Validation) != 2 || len(got.Runs) != 3 || got.Runs[2].Strategy != "candidate" {
		t.Fatal(got)
	}
	check := got.Validation[0]
	if check.Baseline.Logical != 6 || check.Cold.Logical != 6 || check.Candidate.Logical != 6 || check.Stages[0].StartMS != 250 || check.Stages[0].Charges["backbone"] != 60000000 || check.Stages[0].Attempts != 6 {
		t.Fatal(check)
	}
	if check.State != "VIOLATION" || check.First == nil || check.First.Reason != "ttft" || check.First.AtMS < 1000 || check.First.Limit != 1000 {
		t.Fatal(check.First, check)
	}
	if got.Validation[1].Candidate.Retries == 0 {
		t.Fatal(got.Validation[1])
	}
}

func TestCandidateUnknownWhenStageOrClassNotCovered(t *testing.T) {
	b, request := testutil.Fixture(t)
	b.Snapshot.Scenarios[0].RetryPermille = 0
	b.Snapshot.Scenarios[0].DeratePermille = map[string]int64{"backbone": 100}
	x, result := replayFixture(t, b, request, nil)
	x.RPS = 1
	got := runReplay(t, b, request, x, result)
	v := got.Validation[0]
	if len(v.Stages) != 2 || v.State != "UNKNOWN" || len(v.Gaps) == 0 || v.Stages[1].Attempts != 0 {
		t.Fatal(v)
	}
	x.Seconds = 126
	x.DownSec = 126
	x.Workload = "trace"
	x.Trace = []Arrival{{0, 100, 1, 0}, {119900, 1000, 25, 0}, {120900, 100, 1, 0}}
	v = runReplay(t, b, request, x, result).Validation[0]
	if v.Stages[1].StartMS <= 120350 || v.Stages[1].Attempts != 1 || v.Stages[1].Charges["backbone"] <= v.Stages[0].Charges["backbone"] {
		t.Fatal(v)
	}
}

func TestCandidateRejectsUnboundAndCorruptInputs(t *testing.T) {
	b, request := testutil.Fixture(t)
	x, result := replayFixture(t, b, request, nil)
	if _, err := Compare(t.Context(), b, x, nil); err == nil {
		t.Fatal("candidate accepted without evidence")
	}
	result.Evidence.Charges["backbone"]++
	if _, err := BindCandidate(t.Context(), b, x, request, result); err == nil {
		t.Fatal("corrupt proof")
	}
	result.Decision.Proof = model.Hash(result.Evidence)
	x.Candidate.Digest = model.Hash(result.Decision)
	if _, err := BindCandidate(t.Context(), b, x, request, result); err == nil {
		t.Fatal("forged charge")
	}
}

func TestCandidateShowsFirstImpossibleResourceWithoutReleasingBaseline(t *testing.T) {
	b, request := testutil.Fixture(t)
	profile := b.Calibration.Profiles["engine-1"]
	profile.KVBytes = 1
	b.Calibration.Profiles["engine-1"] = profile
	b.Snapshot.Scenarios[0].RetryPermille = 0
	x, result := replayFixture(t, b, request, nil)
	x.Workload = "trace"
	x.Trace = []Arrival{{0, 100, 1, 0}}
	x.Hardware = []Hardware{
		{Pool: "chat-b", GPU: "accel", GPUs: 4, MemoryMiB: 2000, ParametersM: 1, WeightBits: 8, TP: 1, PP: 1, KVBytesPerToken: 1024, PageTokens: 16, LinkMBps: 1000},
		{Pool: "chat-c", GPU: "accel", GPUs: 4, MemoryMiB: 2000, ParametersM: 1, WeightBits: 8, TP: 1, PP: 1, KVBytesPerToken: 1024, PageTokens: 16, LinkMBps: 1000},
	}
	v := runReplay(t, b, request, x, result).Validation[0]
	if v.Baseline.Delivered != 1 || v.Candidate.Delivered != 0 || v.First == nil || v.First.Reason != "resource-budget" || v.First.Resource != "m-b" || v.First.Actual != 114688 || v.First.Limit != v.Stages[0].Charges["m-b"] {
		t.Fatal(v.First, v)
	}
}

func TestCandidatePacesStartsAtSubTickIntervals(t *testing.T) {
	b, request := testutil.Fixture(t)
	b.Snapshot.Pools[1].Healthy = false
	b.Snapshot.Scenarios[0].RetryPermille = 0
	class := &b.Policy.Classes[0]
	class.Input, class.Output, class.RetryPermille, class.Demand = 1, 1, 0, 500
	b.Policy.MaxRPS = 500
	request.Demand = 500
	profile := b.Calibration.Profiles["engine-1"]
	profile.MaxRPS, profile.TTFTms, profile.WireBytes = 505, 50, 1
	b.Calibration.Profiles["engine-1"] = profile
	x, result := replayFixture(t, b, request, nil)
	x.Candidate.PropagationMS = 0
	x.Workload = "trace"
	x.DeadlineMS = 300
	for i := int64(0); i < 1000; i++ {
		x.Trace = append(x.Trace, Arrival{i * 4, 1, 1, 0})
	}
	v := runReplay(t, b, request, x, result).Validation[0]
	if v.Candidate.Delivered != 1000 || v.State != "OBSERVED" || v.Stages[0].Routes[0].PeakInFlight > 25 {
		t.Fatal(v)
	}
}

func TestSingleClassExperimentCannotConfirmMultiClassPlan(t *testing.T) {
	b, request := testutil.Fixture(t)
	b.Snapshot.Scenarios[0].RetryPermille = 0
	b.Policy.MinSamples = 1
	other := b.Policy.Classes[0]
	other.Name = "chat2"
	other.Demand = 3
	request.Demand += 3
	b.Policy.Classes = append(b.Policy.Classes, other)
	x, result := replayFixture(t, b, request, nil)
	x.Workload = "trace"
	x.Trace = []Arrival{{0, 100, 1, 0}}
	v := runReplay(t, b, request, x, result).Validation[0]
	if v.State != "UNKNOWN" || len(v.Gaps) == 0 || v.Gaps[0] != "other-traffic-classes" {
		t.Fatal(v)
	}
}

func TestRegionalReplayChargesAndConsumesFullColdPrefix(t *testing.T) {
	b, request := testutil.Fixture(t)
	b.Policy.Regional = map[string]string{"gw-b": "edge-b", "gw-c": "edge-c"}
	b.Policy.Observer = "observer"
	b.Snapshot.Scenarios[0].RetryPermille = 0
	x, result := replayFixture(t, b, request, nil)
	x.Workload = "trace"
	x.Trace = []Arrival{{0, 1000, 1, 0}}
	got := runReplay(t, b, request, x, result)
	if got.Validation[0].Stages[0].Charges["p-b"] != result.Evidence.Charges["p-b"] {
		t.Errorf("incorrect prefill budget %v vs %v", got.Validation[0].Stages[0], result.Evidence.Charges)
	}
	for _, r := range got.Runs {
		if r.ReusedTokens != 0 || r.PrefillTokens != 1000 {
			t.Errorf("unlocked regional prefix credited: %v", r)
		}
	}
	if b.Snapshot.Pools[0].Prefix["chat"][0].Tokens != 800 {
		t.Fatal("frozen input changed")
	}
}

func TestBoundCandidateRejectsClassAndTenantSubstitution(t *testing.T) {
	b, e := testutil.Fixture(t)
	x, r := replayFixture(t, b, e, nil)
	c, err := BindCandidate(t.Context(), b, x, e, r)
	if err != nil {
		t.Fatal(err)
	}
	b.Tenant = "another"
	if _, err := CompareCandidate(t.Context(), b, x, c, nil); err == nil {
		t.Error("cross-tenant replay accepted")
	}
	b.Tenant = "team"
	x.Candidate.PlanID = "other"
	if _, err := CompareCandidate(t.Context(), b, x, c, nil); err == nil {
		t.Error("plan substitution accepted")
	}
}

func TestStageMinimumSamplesCannotBorrowFromBeforeTheFault(t *testing.T) {
	b, e := testutil.Fixture(t)
	b.Policy.MinSamples = 2
	b.Snapshot.Scenarios[0].RetryPermille = 0
	x, r := replayFixture(t, b, e, nil)
	x.FailureSec = 2
	x.Workload = "trace"
	x.Trace = []Arrival{{0, 100, 1, 0}, {500, 100, 1, 0}, {2200, 100, 1, 0}}
	v := runReplay(t, b, e, x, r).Validation[0]
	if v.State != "UNKNOWN" || len(v.Gaps) == 0 || v.Candidate.Good != 3 {
		t.Fatal(v)
	}
}
