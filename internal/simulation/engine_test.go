package simulation

import (
	"context"
	"reflect"
	"testing"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func scenario(b planner.Bundle) Scenario {
	return Scenario{RequestID: "trial", Snapshot: model.Hash(b.Snapshot), Class: "chat", Failure: "power-b", RPS: 50, Seconds: 6, FailureSec: 2, DownSec: 2, DeadlineMS: 9500, Retries: 2, Seed: 42, Trace: []Arrival{}}
}
func trial(t *testing.T, b planner.Bundle, s Scenario) Result {
	t.Helper()
	r, err := Run(t.Context(), b, s)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []Metrics{r.Predicted, r.Cold} {
		if m.Logical != m.Delivered+m.Rejected+m.Interrupted+m.Timeout+m.Cancelled || m.Good > m.Delivered || m.Attempts > m.Logical+m.Retries {
			t.Fatal("missing accounting", m)
		}
		var count int64
		for _, p := range m.Series {
			count += p.Completed
		}
		last := m.Series[len(m.Series)-1]
		if count != m.Delivered || last.KVBytes+last.Queue+last.Running != 0 {
			t.Fatal(m)
		}
	}
	return r
}
func TestDeterministicFailureAndColdFallback(t *testing.T) {
	b, _ := testutil.Fixture(t)
	s := scenario(b)
	r := trial(t, b, s)
	if !reflect.DeepEqual(r, trial(t, b, s)) {
		t.Fatal("non deterministic replay")
	}
	m := r.Predicted
	if m.Logical != 300 || m.Interrupted == 0 || m.Retries == 0 || m.Delivered == 0 || m.TTFT99 < 250 || m.TPOT99 < 25 || m.ReusedTokens == 0 || r.Cold.ReusedTokens != 0 {
		t.Fatal(m)
	}
	b.Snapshot.SourceLost = true
	s.Snapshot = model.Hash(b.Snapshot)
	v := trial(t, b, s)
	if !reflect.DeepEqual(v.Predicted, v.Cold) {
		t.Fatal("cache credit after source loss")
	}
}
func TestTraceAndBottlenecks(t *testing.T) {
	b, _ := testutil.Fixture(t)
	s := scenario(b)
	s.Failure = "idc-a"
	s.Trace = []Arrival{{0, 100, 4, 50}, {500, 100, 3, 0}, {900, 150, 1, 0}}
	r := trial(t, b, s)
	if r.Predicted.Cancelled != 1 || r.Predicted.Delivered != 2 || r.Predicted.GeneratedTokens != 4 {
		t.Fatal(r.Predicted)
	}
	for _, key := range []string{"m-b", "m-c"} {
		v := b.Snapshot.Resources[key]
		v.Pending = v.Capacity - v.Protected
		b.Snapshot.Resources[key] = v
	}
	s.Snapshot = model.Hash(b.Snapshot)
	m := trial(t, b, s).Predicted
	if m.Rejected != 2 || m.PeakKV != 0 || m.PeakQueue == 0 {
		t.Fatal(m)
	}
}
func TestRateAboveOneArrivalPerTick(t *testing.T) {
	b, _ := testutil.Fixture(t)
	b.Snapshot.Pools[1].Healthy = false
	p := b.Calibration.Profiles["engine-1"]
	p.MaxRPS = 405
	p.WireBytes = 1
	p.TTFTms = 50
	b.Calibration.Profiles["engine-1"] = p
	s := scenario(b)
	s.Failure = "power-c"
	s.DeadlineMS = 300
	for i := int64(0); i < 1000; i++ {
		s.Trace = append(s.Trace, Arrival{AtMS: i * 4, Input: 1, Output: 1})
	}
	if m := trial(t, b, s).Predicted; m.Delivered != 1000 {
		t.Fatal(m)
	}
}
func TestRejectInvalidAndCancelledRuns(t *testing.T) {
	b, _ := testutil.Fixture(t)
	for _, change := range []func(*Scenario){
		func(s *Scenario) { s.Failure = "bad" },
		func(s *Scenario) { s.Snapshot = "old" },
		func(s *Scenario) { s.RPS = 4000 },
		func(s *Scenario) { s.Trace = []Arrival{{100, 100, 1, 50}} },
		func(s *Scenario) { s.Trace = []Arrival{{20, 100, 1, 0}, {0, 1, 1, 0}} },
	} {
		s := scenario(b)
		change(&s)
		if _, err := Run(t.Context(), b, s); err == nil {
			t.Fatal(s)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Run(ctx, b, scenario(b)); err == nil {
		t.Fatal("ignored cancellation")
	}
}
