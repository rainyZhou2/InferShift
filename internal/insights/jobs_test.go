package insights

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/simulation"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func fixture(t *testing.T) (*control.Service, control.Identity, simulation.Experiment) {
	t.Helper()
	b, _ := testutil.Fixture(t)
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(1800000000, 0) }}
	m, err := control.Publish(t.Context(), s.DB, b)
	if err != nil {
		t.Fatal(err)
	}
	a := control.Identity{Tenant: b.Tenant, Scope: b.Scope, Subject: "operator", Role: "operator"}
	x := simulation.Experiment{Scenario: simulation.Scenario{RequestID: "job1", Class: "chat", Snapshot: m.Snapshot, Failure: "power-c", RPS: 10, Seconds: 6, FailureSec: 2, DownSec: 2, DeadlineMS: 8000, Seed: 1, Trace: []simulation.Arrival{}}, MaxBatch: 20, BatchTokens: 1024, Workload: "steady", Strategies: []string{"queue", "cold"}, Measurements: []simulation.Measurement{}, Hardware: []simulation.Hardware{}, Faults: []simulation.Fault{}}
	return s, a, x
}

func checkCode(t *testing.T, err error, code string) {
	t.Helper()
	var f *model.Fault
	if !errors.As(err, &f) || f.Code != code {
		t.Fatalf("wanted %s, got %v", code, err)
	}
}

func TestCancellationFencesOldAndRecoveredWorker(t *testing.T) {
	s, a, x := fixture(t)
	ctx := t.Context()
	j, err := submit(ctx, s, a, x)
	if err != nil {
		t.Fatal(err)
	}
	key := platform.Domain(a) + j.ID
	claimed, err := claim(ctx, s, key)
	if err != nil || claimed.Attempt != 1 {
		t.Fatal(claimed, err)
	}
	old := Cancel{RequestID: "cancel", Version: j.Version}
	_, err = cancelJob(ctx, s, a, j.ID, old)
	checkCode(t, err, "stale-version")
	cancel := Cancel{RequestID: "cancel", Version: claimed.Version}
	stopped, err := cancelJob(ctx, s, a, j.ID, cancel)
	if err != nil || stopped.State != "CANCELLED" {
		t.Fatal(stopped, err)
	}
	dup, err := cancelJob(ctx, s, a, j.ID, cancel)
	if err != nil || dup.Version != stopped.Version {
		t.Fatal(dup, err)
	}
	if err := publish(ctx, s, key, claimed.Attempt, &simulation.Comparison{TraceHash: "late"}, ""); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := compute(ctx, s, key); err != nil {
		t.Fatal(err)
	}
	got, err := detail(ctx, s, a, j.ID)
	if err != nil || got.Report != nil || got.State != "CANCELLED" {
		t.Fatal(got, err)
	}
}
func TestRecoverFromInterruptedWorkerUsesFrozenSnapshot(t *testing.T) {
	s, a, x := fixture(t)
	ctx := t.Context()
	j, err := submit(ctx, s, a, x)
	if err != nil {
		t.Fatal(err)
	}
	key := platform.Domain(a) + j.ID
	first, err := claim(ctx, s, key)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := testutil.Fixture(t)
	b.Snapshot.Revision++
	b.Snapshot.Pools[0].Healthy = false
	if _, err := control.Publish(ctx, s.DB, b); err != nil {
		t.Fatal(err)
	}
	if err := compute(ctx, s, key); err != nil {
		t.Fatal(err)
	}
	if err := publish(ctx, s, key, first.Attempt, nil, "stale"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	got, err := detail(ctx, s, a, j.ID)
	if err != nil || got.State != "SUCCEEDED" || got.Completed != 2 || got.Attempt != 2 || got.Report == nil || len(got.Report.Runs) != 2 || got.Report.Runs[0].ReusedTokens == 0 {
		t.Fatal(got, err)
	}
	dup, err := submit(ctx, s, a, x)
	if err != nil || dup.ID != j.ID || dup.Version != j.Version {
		t.Fatal(dup, err)
	}
	x.RPS++
	_, err = submit(ctx, s, a, x)
	checkCode(t, err, "idempotency-conflict")
	a.Tenant = "other"
	if _, err := detail(ctx, s, a, j.ID); !errors.Is(err, store.Missing) {
		t.Fatal(err)
	}
}
func TestBoundedQueueWithCompetingWorkers(t *testing.T) {
	s, a, x := fixture(t)
	ctx := t.Context()
	for i := 0; i < maxPending; i++ {
		x.RequestID = fmt.Sprintf("job-%d", i)
		if _, err := submit(ctx, s, a, x); err != nil {
			t.Fatal(err)
		}
	}
	x.RequestID = "overflow"
	_, err := submit(ctx, s, a, x)
	checkCode(t, err, "queue-full")
	active, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { Run(active, s) })
	}
	defer func() { cancel(); wg.Wait() }()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		list, err := recent(ctx, s, a)
		if err != nil || len(list) != maxPending {
			t.Fatal(list, err)
		}
		n := 0
		for _, j := range list {
			if j.State == "SUCCEEDED" && j.Attempt == 1 {
				n++
			}
		}
		if n == maxPending {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("workers failed to drain queue")
}

func TestWorkerRejectsChangedExperimentAndBoundsRecoveries(t *testing.T) {
	s, a, x := fixture(t)
	ctx := t.Context()
	j, err := submit(ctx, s, a, x)
	if err != nil {
		t.Fatal(err)
	}
	key := platform.Domain(a) + j.ID
	x.RPS++
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error { tx.Put("experiment-spec/"+key, x); return nil }); err != nil {
		t.Fatal(err)
	}
	if err := compute(ctx, s, key); err != nil {
		t.Fatal(err)
	}
	rows, err := recent(ctx, s, a)
	if err != nil || rows[0].State != "FAILED" || rows[0].Code != "input-mismatch" {
		t.Fatal(rows, err)
	}
	x.RequestID = "lost"
	j, err = submit(ctx, s, a, x)
	if err != nil {
		t.Fatal(err)
	}
	key = platform.Domain(a) + j.ID
	for i := 0; i < 3; i++ {
		if _, err := claim(ctx, s, key); err != nil {
			t.Fatal(err)
		}
	}
	if err := compute(ctx, s, key); err != nil {
		t.Fatal(err)
	}
	d, err := detail(ctx, s, a, j.ID)
	if err != nil || d.State != "FAILED" || d.Report != nil || d.Attempt != 3 {
		t.Fatal(d, err)
	}
}

func TestCancellationReleasesRunningSolver(t *testing.T) {
	s, a, x := fixture(t)
	ctx := t.Context()
	j, err := submit(ctx, s, a, x)
	if err != nil {
		t.Fatal(err)
	}
	key := platform.Domain(a) + j.ID
	first, err := claim(ctx, s, key)
	if err != nil {
		t.Fatal(err)
	}
	work, stop := runningContext(ctx, s, key, first.Attempt)
	defer stop()
	if _, err := cancelJob(ctx, s, a, j.ID, Cancel{RequestID: "stop", Version: first.Version}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-work.Done():
		if work.Err() != context.Canceled {
			t.Fatal(work.Err())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled simulation is still holding CPU")
	}
}
