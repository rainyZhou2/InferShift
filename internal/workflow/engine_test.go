package workflow

import (
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"testing"
	"time"
)

func setup(t *testing.T) (*control.Service, control.Identity, *int64, Recipe) {
	n := int64(1000)
	s := &control.Service{DB: &testutil.Memory{}, Now: func() time.Time { return time.Unix(n, 0) }}
	a := control.Identity{Tenant: "team", Scope: "app", Role: "operator", Subject: "owner"}
	if err := store.Update(t.Context(), s.DB, func(tx *store.Tx) error {
		tx.Put("fleet/team/app/east", fleet.Cluster{Config: fleet.Config{ID: "east", Pool: "alpha"}, State: "ACTIVE", Generation: 2, Version: 2, Alarms: []fleet.Alarm{{ID: "event", Kind: "OFFLINE", Level: "critical", Opened: 990}}})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	r := Recipe{ID: "isolate", Name: "隔离", Target: "east", Trigger: "ALARM", Signal: "OFFLINE", Enabled: true, Steps: []Step{{Kind: "DRAIN", When: "CRITICAL"}, {Kind: "WAIT", DelaySec: 10}, {Kind: "CHECK"}}}
	if _, err := Change(t.Context(), s, a, Command{RequestID: "save", Action: "SAVE", Recipe: r}); err != nil {
		t.Fatal(err)
	}
	r.Version = 1
	return s, a, &n, r
}
func TestTriggerApprovalAndResume(t *testing.T) {
	s, a, n, r := setup(t)
	ctx := t.Context()
	key := "team/app/isolate"
	for range 2 {
		if err := schedule(ctx, s, key); err != nil {
			t.Fatal(err)
		}
		*n += 15
	}
	ks, err := s.DB.Scan(ctx, "flow/", "", 10)
	if err != nil || len(ks) != 1 {
		t.Fatal(err, ks)
	}
	id := ks[0][len("flow/team/app/"):]
	runKey := "team/app/" + id
	run := func() Execution {
		t.Helper()
		if err := advance(ctx, s, runKey); err != nil {
			t.Fatal(err)
		}
		v, err := store.Get[Execution](ctx, s.DB, "runs/"+runKey)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	v := run()
	if v.State != "APPROVAL" || v.TargetVersion != 2 {
		t.Fatal(v)
	}
	cmd := Command{Action: "APPROVE", ID: id, Version: v.Version, RequestID: "approval", Digest: v.Digest}
	a.Role = "approver"
	if _, err := Change(ctx, s, a, cmd); err == nil {
		t.Fatal("self approval")
	}
	a.Subject = "reviewer"
	for range 2 {
		if _, err := Change(ctx, s, a, cmd); err != nil {
			t.Fatal(err)
		}
	}
	v = run()
	c, _ := store.Get[fleet.Cluster](ctx, s.DB, "fleet/team/app/east")
	if c.State != "DRAINING" || c.Version != 3 || v.Index != 0 || v.State != "READBACK" {
		t.Fatal(c, v)
	}
	*n += 5
	confirmDrain(t, s, *n)
	if v = run(); v.Index != 1 {
		t.Fatal(v)
	}
	v = run()
	if run().Index != 2 || v.Due != *n+10 {
		t.Fatal(v)
	}
	*n += 11
	if run().State != "DONE" {
		t.Fatal(r)
	}
}
func TestCancelAndNoUnsafeRecipe(t *testing.T) {
	s, a, _, r := setup(t)
	ctx := t.Context()
	r.Steps = []Step{{Kind: "APPLY"}}
	if _, err := Change(ctx, s, a, Command{RequestID: "bad", Action: "SAVE", Recipe: r}); err == nil {
		t.Fatal("authority escalation")
	}
	id, err := Change(ctx, s, a, Command{RequestID: "go", Action: "START", ID: r.ID, Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Change(ctx, s, a, Command{RequestID: "stop", Action: "CANCEL", ID: id, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if err := advance(ctx, s, "team/app/"+id); err != nil {
		t.Fatal(err)
	}
	v, _ := store.Get[Execution](ctx, s.DB, "runs/team/app/"+id)
	if v.State != "CANCELLED" {
		t.Fatal(v)
	}
}

func TestWaitIsNotSkippedWhenFinal(t *testing.T) {
	s, a, now, r := setup(t)
	r.Steps = []Step{{Kind: "WAIT", DelaySec: 30}}
	if _, err := Change(t.Context(), s, a, Command{RequestID: "edit", Action: "SAVE", Recipe: r}); err != nil {
		t.Fatal(err)
	}
	id, err := Change(t.Context(), s, a, Command{RequestID: "go", Action: "START", ID: r.ID, Version: 2})
	if err != nil {
		t.Fatal(err)
	}
	key := "team/app/" + id
	for _, expected := range []string{"RUNNING", "DONE"} {
		if err := advance(t.Context(), s, key); err != nil {
			t.Fatal(err)
		}
		e, err := store.Get[Execution](t.Context(), s.DB, "runs/"+key)
		if err != nil || e.State != expected {
			t.Fatal(e, err)
		}
		*now += 31
	}
}

func TestRejectUnavailableBindings(t *testing.T) {
	s, a, _, r := setup(t)
	r.Steps = []Step{{Kind: "HOLD"}}
	r.Plan = "missing"
	if _, err := Change(t.Context(), s, a, Command{RequestID: "bind", Action: "SAVE", Recipe: r}); err == nil {
		t.Error("missing binding accepted")
	}
	r.Steps = []Step{{Kind: "CHECK"}}
	r.Plan = ""
	if err := store.Update(t.Context(), s.DB, func(tx *store.Tx) error {
		tx.Put("fleet/team/app/east", fleet.Cluster{Config: fleet.Config{ID: "east"}, State: "RETIRED"})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := Change(t.Context(), s, a, Command{RequestID: "retired", Action: "SAVE", Recipe: r}); err == nil {
		t.Error("retired target accepted")
	}
}
