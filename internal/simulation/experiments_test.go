package simulation

import (
	"context"
	"reflect"
	"testing"

	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func experiment(b planner.Bundle) Experiment {
	return Experiment{Scenario: scenario(b), Workload: "steady", Strategies: []string{"queue", "cold", "affinity", "round-robin"}, MaxBatch: 128, BatchTokens: 4096}
}

func TestCompareReplaysSameLoadAndConservesRequests(t *testing.T) {
	b, _ := testutil.Fixture(t)
	for _, workload := range []string{"steady", "burst", "long-tail", "ramp"} {
		spec := experiment(b)
		spec.Workload = workload
		var done []int
		got, err := Compare(t.Context(), b, spec, func(n int) error { done = append(done, n); return nil })
		if err != nil || len(got.Runs) != 4 || !reflect.DeepEqual(done, []int{1, 2, 3, 4}) {
			t.Fatal(done, err)
		}
		if got.TraceHash == "" || got.Runs[1].ReusedTokens != 0 || got.Runs[2].ReusedTokens == 0 {
			t.Fatalf("%s missing evidence", workload)
		}
		dup, err := Compare(t.Context(), b, spec, nil)
		if err != nil || !reflect.DeepEqual(dup, got) {
			t.Fatalf("%s not deterministic", workload)
		}
		for _, m := range got.Runs {
			if m.Logical != 300 || m.Logical != m.Delivered+m.Timeout+m.Rejected+m.Cancelled+m.Interrupted {
				t.Fatal(m)
			}
		}
	}
}
func TestLocalMemoryBatchNetworkAndAdditionalFailuresLimitWork(t *testing.T) {
	b, _ := testutil.Fixture(t)
	x := experiment(b)
	x.Failure = "power-c"
	x.FailureSec = 0
	x.DownSec = 30
	x.RPS = 1
	x.Trace = []Arrival{{0, 100, 1, 0}, {0, 100, 1, 0}, {1000, 100, 1, 0}}
	x.Workload = "trace"
	x.MaxBatch = 1
	x.Hardware = []Hardware{{Pool: "chat-b", GPU: "accel", GPUs: 8, MemoryMiB: 1000, ParametersM: 1000, WeightBits: 8, TP: 2, PP: 2, KVBytesPerToken: 1024, PageTokens: 16, RTTMS: 300, LinkMBps: 120}}
	check := func() Metrics {
		got, err := Compare(t.Context(), b, x, nil)
		if err != nil {
			t.Fatal(err)
		}
		return got.Runs[0].Metrics
	}
	m := check()
	if m.Delivered != 3 || m.TTFT99 < 800 || m.PeakQueue < 1 || m.PeakKV != 114688 {
		t.Fatal(m)
	}
	x.Faults = []Fault{{Domain: "wan", StartSec: 0, DownSec: 30}}
	if m := check(); m.Delivered != 0 || m.Rejected != 3 {
		t.Fatal(m)
	}
	x.Faults = nil
	x.Hardware[0].MemoryMiB = 1
	if m := check(); m.Delivered != 0 || m.PeakKV != 0 {
		t.Fatal(m)
	}
	x.Hardware[0].TP = 3
	if _, err := Compare(t.Context(), b, x, nil); err == nil {
		t.Fatal("impossible TP group")
	}
}
func TestCalibrationUsesOnlyTrainingRowsAndRejectsLeakage(t *testing.T) {
	b, _ := testutil.Fixture(t)
	x := experiment(b)
	for i, id := range []string{"a", "b", "c", "d"} {
		x.Measurements = append(x.Measurements, Measurement{Incident: id, Key: "engine-1", At: int64(i + 1), PredictedMS: 250, ActualMS: 500, PredictedTPOT: 25, ActualTPOT: 30, PredictedRPS: 100, ActualRPS: 80})
	}
	x.Measurements[3].ActualMS = 550
	x.Measurements[3].Holdout = true
	r, err := Compare(t.Context(), b, x, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Fits) != 1 || r.Fits[0].TTFTMS != 500 || r.Fits[0].TTFTErrorMS != 50 || r.Fits[0].MaxRPS != 80 || r.Runs[0].TTFT99 < 500 {
		t.Fatal(r.Fits)
	}
	if b.Calibration.Profiles["engine-1"].TTFTms != 250 {
		t.Fatal("modified catalog")
	}
	x.Measurements[3].Incident = "a"
	if _, err := Compare(t.Context(), b, x, nil); err == nil {
		t.Fatal("holdout reused")
	}
}
func TestInvalidExperimentAndCancelledComparison(t *testing.T) {
	b, _ := testutil.Fixture(t)
	for _, change := range []func(*Experiment){
		func(x *Experiment) { x.Strategies = []string{"cold", "cold"} },
		func(x *Experiment) { x.Strategies = []string{"invalid"} },
		func(x *Experiment) { x.MaxBatch = 0 },
		func(x *Experiment) { x.Workload = "trace" },
		func(x *Experiment) { x.Faults = []Fault{{Domain: "absent", StartSec: 2, DownSec: 20}} },
	} {
		x := experiment(b)
		change(&x)
		if _, err := Compare(t.Context(), b, x, nil); err == nil {
			t.Fatal(x)
		}
	}
	if r, err := Compare(t.Context(), b, experiment(b), func(int) error { return context.Canceled }); err != context.Canceled || len(r.Runs) != 0 {
		t.Fatal(err)
	}
}

func TestIndividualRequestCannotBorrowMemoryAcrossReplicas(t *testing.T) {
	b, _ := testutil.Fixture(t)
	x := experiment(b)
	x.Failure = "power-c"
	x.FailureSec = 0
	x.DownSec = 30
	x.Workload = "trace"
	x.Trace = []Arrival{{0, 100, 1, 0}}
	x.Hardware = []Hardware{{Pool: "chat-b", GPU: "accel", GPUs: 4, MemoryMiB: 2, ParametersM: 1, WeightBits: 8, TP: 1, PP: 1, KVBytesPerToken: 15000, PageTokens: 16, RTTMS: 1, LinkMBps: 1000}}
	report, err := Compare(t.Context(), b, x, nil)
	if err != nil || report.Runs[0].Delivered != 0 {
		t.Fatalf("single replica overflow: %v %v", err, report.Runs[0].Delivered)
	}
}

func TestLatencyIncludesWirePropagationOnFastLinks(t *testing.T) {
	b, _ := testutil.Fixture(t)
	x := experiment(b)
	x.Failure = "power-c"
	x.FailureSec = 0
	x.DownSec = 30
	x.Workload = "trace"
	x.Trace = []Arrival{{0, 100, 1, 0}}
	x.Hardware = []Hardware{{Pool: "chat-b", GPU: "accel", GPUs: 4, MemoryMiB: 2000, ParametersM: 1, WeightBits: 8, TP: 1, PP: 1, KVBytesPerToken: 15000, PageTokens: 16, RTTMS: 100, LinkMBps: 1000}}
	report, err := Compare(t.Context(), b, x, nil)
	if err != nil || report.Runs[0].TTFT99 < 350 {
		t.Fatal("RTT must be additive", err, report.Runs[0].TTFT99)
	}
}
