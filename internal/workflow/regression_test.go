package workflow

import (
	"context"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"testing"
)

func TestRegressionExpiryReadback(t *testing.T) {
	s, a, n, r := setup(t)
	ctx := t.Context()
	r.Steps = r.Steps[:1]
	if _, err := Change(ctx, s, a, Command{Action: "SAVE", RequestID: "change", Recipe: r}); err != nil {
		t.Fatal(err)
	}
	id, err := Change(ctx, s, a, Command{Action: "START", RequestID: "run", ID: r.ID, Version: 2})
	if err != nil {
		t.Fatal(err)
	}
	k := "team/app/" + id
	run := func() Execution {
		if err := advance(ctx, s, k); err != nil {
			t.Fatal(err)
		}
		e, err := store.Get[Execution](ctx, s.DB, "runs/"+k)
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := run()
	a.Role = "approver"
	a.Subject = "other"
	if _, err := Change(ctx, s, a, Command{Action: "APPROVE", RequestID: "approval", ID: id, Version: e.Version, Digest: e.Digest}); err != nil {
		t.Fatal(err)
	}
	e = run()
	if e.State != "READBACK" {
		t.Fatal(e)
	}
	*n = e.Deadline + 60
	confirmDrain(t, s, *n)
	e = run()
	t.Logf("deadline=%d first drainage evidence=%d state=%s result=%s", e.Deadline, *n, e.State, e.Evidence[0].Result)
	if e.State != "FAILED" || e.Evidence[0].Readback == "" || e.Evidence[0].Result != "readback-late" {
		t.Error("workflow accepted readback after deadline")
	}
}

type regressionslow struct {
	store.Backend
	now   *int64
	reads int
}

func (s *regressionslow) Get(ctx context.Context, key string) (store.Entry, error) {
	if key == "fleet/team/app/east" {
		s.reads++
		if s.reads == 2 {
			*s.now += 3
		}
	}
	return s.Backend.Get(ctx, key)
}
func TestRegressionLateApprovalCommit(t *testing.T) {
	s, a, n, r := setup(t)
	ctx := t.Context()
	id, err := Change(ctx, s, a, Command{Action: "START", RequestID: "run", ID: r.ID, Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	k := "team/app/" + id
	run := func() Execution {
		if err := advance(ctx, s, k); err != nil {
			t.Fatal(err)
		}
		e, err := store.Get[Execution](ctx, s.DB, "runs/"+k)
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := run()
	a.Role = "approver"
	a.Subject = "other"
	if _, err := Change(ctx, s, a, Command{Action: "APPROVE", RequestID: "approval", ID: id, Version: e.Version, Digest: e.Digest}); err != nil {
		t.Fatal(err)
	}
	*n += 119
	s.DB = &regressionslow{Backend: s.DB, now: n}
	e = run()
	c, err := store.Get[fleet.Cluster](ctx, s.DB, "fleet/team/app/east")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("approvedAt=%d approvedUntil=%d submittedAt=%d workflowState=%s clusterState=%s", e.Evidence[0].ApprovedAt, e.ApprovedUntil, e.Evidence[0].SubmittedAt, e.State, c.State)
	if e.State != "FAILED" || e.Evidence[0].SubmittedAt != 0 || c.State != "ACTIVE" {
		t.Error("approved operation committed after validity period")
	}
}

func TestRegressionAdvisoryConsistency(t *testing.T) {
	s, a, n, r := setup(t)
	ctx := t.Context()
	b, e := testutil.Fixture(t)
	b.Scope = a.Scope
	*n = b.Snapshot.AsOf
	if _, err := control.Publish(ctx, s.DB, b); err != nil {
		t.Fatal(err)
	}
	if err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var c fleet.Cluster
		if err := tx.Read("fleet/team/app/east", &c); err != nil {
			return err
		}
		c.Pool = "chat-b"
		tx.Put("fleet/team/app/east", c)
		tx.Put("binding/team/app/chat-b", fleet.Binding{ID: "east", Enabled: false})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	r.Steps = []Step{{Kind: "EVALUATE"}}
	if _, err := Change(ctx, s, a, Command{Action: "SAVE", RequestID: "edit", Recipe: r}); err != nil {
		t.Fatal(err)
	}
	id, err := Change(ctx, s, a, Command{Action: "START", RequestID: "start", ID: r.ID, Version: 2})
	if err != nil {
		t.Fatal(err)
	}
	k := "team/app/" + id
	if err := advance(ctx, s, k); err != nil {
		t.Fatal(err)
	}
	row, err := store.Get[Execution](ctx, s.DB, "runs/"+k)
	if err != nil || row.Preview == nil {
		t.Fatal(err, row)
	}
	e = testutil.Bind(b, e)
	e.Mode = "Advisory"
	e.Failed = []string{"chat-b"}
	e.Seed = 0
	e.RequestID = row.Preview.RequestID
	a.Role = "sre"
	a.Subject = "sre"
	if _, err := s.Evaluate(ctx, a, e); err != nil {
		t.Fatal(err)
	}
	planID, err := store.Get[string](ctx, s.DB, "decisions/team/app/"+e.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Compute(ctx, "team/app/"+planID); err != nil {
		t.Fatal(err)
	}
	plan, err := s.Decision(ctx, a, e.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("same snapshot=%v mode=%s req=%s failed=%v demand=%d workflow=%s direct=%s limits=%v", row.Preview.Snapshot == plan.Decision.Snapshot, e.Mode, e.RequestID, e.Failed, e.Demand, row.Preview.Verdict, plan.Decision.Verdict, plan.Decision.Steps)
	evidence, err := s.Evidence(ctx, a, row.Preview.Proof)
	if err != nil || evidence.PoolSources["chat-c"] != "SNAPSHOT" || evidence.PoolSources["chat-b"] != "REGISTRY" {
		t.Errorf("pool sources missing: %v %v", evidence.PoolSources, err)
	}
	if plan.Decision.Proof != row.Preview.Proof || plan.Decision.Verdict != row.Preview.Verdict {
		t.Error("Advisory differs between workflow and regular evaluation")
	}
}

func TestEvidenceArrivingAfterReadbackTimeoutCannotAdvance(t *testing.T) {
	s, a, n, r := setup(t)
	ctx := t.Context()
	id, err := Change(ctx, s, a, Command{Action: "START", RequestID: "timed", ID: r.ID, Version: r.Version})
	if err != nil {
		t.Fatal(err)
	}
	k := "team/app/" + id
	run := func() Execution {
		t.Helper()
		if err := advance(ctx, s, k); err != nil {
			t.Fatal(err)
		}
		e, err := store.Get[Execution](ctx, s.DB, "runs/"+k)
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := run()
	a.Role, a.Subject = "approver", "review"
	if _, err := Change(ctx, s, a, Command{Action: "APPROVE", ID: id, Version: e.Version, Digest: e.Digest, RequestID: "okay"}); err != nil {
		t.Fatal(err)
	}
	e = run()
	*n = e.Deadline
	if e = run(); e.State != "FAILED" || e.Evidence[0].Readback != "" {
		t.Fatal(e)
	}
	*n += 60
	confirmDrain(t, s, *n)
	e = run()
	if e.Index != 0 || e.State != "FAILED" || e.Evidence[0].Readback == "" || e.Evidence[0].ObservedAt != *n {
		t.Fatal("late evidence missing or execution resumed", e)
	}
}
