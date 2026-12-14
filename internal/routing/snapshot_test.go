package routing

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestSnapshotRequiresTrackedReservationAndColdProfile(t *testing.T) {
	b, e := testutil.Fixture(t)
	b.Policy.Guarded = true
	e.Mode = "Guarded"
	e = testutil.Bind(b, e)
	s := &control.Service{DB: &testutil.Memory{}, Guarded: true, Now: func() time.Time { return time.Unix(b.Snapshot.AsOf, 0) }}
	ctx := t.Context()
	if _, err := control.Publish(ctx, s.DB, b); err != nil {
		t.Fatal(err)
	}
	domain := b.Tenant + "/" + b.Scope + "/"
	c := Catalog{nil, s, func(context.Context, *control.Service, string) ([]platform.Target, error) {
		return []platform.Target{}, nil
	}, NewScheduler()}
	p, _, _ := sampleSchedule()
	l := model.Limit{Pool: "chat-c", Ingress: "gw-c", Class: "chat", RPS: 1, InFlight: 1, Retry: 1}
	plan := control.Plan{ID: "plan", Domain: domain, Version: 3, Request: e, Decision: model.Decision{Mode: "Guarded", Verdict: "CANDIDATE", Steps: []model.Step{{Limits: []model.Limit{l}}}}, Expires: s.Now().Unix() + 120, Policy: b.Policy, State: "VERIFYING", Config: map[string]string{l.Route(): "config-1"}, Reserved: true, QuotaTracked: true}
	write := func(rps int64) {
		if err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
			tx.Put("plans/"+domain+plan.ID, plan)
			tx.Put("routing/policy/"+domain, p)
			tx.Put("quota/"+domain, platform.Quota{RPS: rps})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(ok bool) {
		t.Helper()
		snap, err := c.snapshot(ctx, domain, plan.ID)
		if ok != (err == nil) || ok && len(snap.Bindings) != 1 {
			t.Fatalf("expected ok=%v, got %v %+v", ok, err, snap)
		}
	}
	write(2)
	check(false)
	plan.Applied = s.Now().Unix() - 61
	write(2)
	check(false)
	plan.Applied = s.Now().Unix() - 60
	write(2)
	check(true)
	view, err := c.snapshot(ctx, domain, plan.ID)
	if err != nil || view.Until != s.Now().Unix()+1 {
		t.Fatal("snapshot exceeded telemetry lifetime", view.Until, err)
	}
	write(1)
	check(false)
	plan.QuotaTracked = false
	write(2)
	check(false)
	plan.QuotaTracked = true
	plan.State = "HOLD"
	write(2)
	check(false)
	plan.State = "COMMITTED"
	l.Pool = "chat-b"
	l.Ingress = "gw-b"
	plan.Config[l.Route()] = "config-1"
	plan.Decision.Steps[0].Limits[0] = l
	write(2)
	check(false)
}

func TestManagedSnapshotOnlyProjectsLiveAtomicPermit(t *testing.T) {
	ctx := t.Context()
	b, e := testutil.Fixture(t)
	b.Policy.Guarded, b.Policy.AllowStatic = true, true
	b.Policy.Observer = "observer"
	b.Policy.Regional = map[string]string{"gw-b": "region-b", "gw-c": "region-c"}
	e.Mode, e.AtomicShards = "Guarded", true
	e = testutil.Bind(b, e)
	now := time.Unix(b.Snapshot.AsOf, 0)
	result := planner.Evaluate(ctx, e, "plan", b, nil, now)
	if !result.Evidence.CheckAtomic(result.Decision) {
		t.Fatal("invalid fixture")
	}
	s := &control.Service{DB: &testutil.Memory{}, Guarded: true, StrictObservations: true, Trust: 1, Now: func() time.Time { return now }}
	if _, err := control.Publish(ctx, s.DB, b); err != nil {
		t.Fatal(err)
	}
	domain := b.Tenant + "/" + b.Scope + "/"
	c := Catalog{Service: s, Scheduler: NewScheduler(), Live: func(context.Context, *control.Service, string) ([]platform.Target, error) {
		return []platform.Target{}, nil
	}}
	plan := control.Plan{Domain: domain, ID: "plan", Request: e, Decision: result.Decision, Config: result.Evidence.Config, Charges: result.Evidence.Charges, Policy: b.Policy, Version: 3, State: "APPLYING", Reserved: true, QuotaTracked: true, Expires: now.Unix() + 120}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	commit := struct {
		Plan, Resources string
		Grants          []string
		Cells           map[string][]string
	}{Plan: model.Hash(plan.Decision), Resources: model.Hash(plan.Charges), Cells: result.Evidence.Cells}
	for _, l := range plan.Decision.Steps[0].Limits {
		cmd := authority.Payload{ID: model.NewID(), Atomic: plan.Decision.AtomicDigest, Plan: commit.Plan, Resources: commit.Resources, Trust: s.Trust, Limits: []model.Limit{l}, Audience: l.Ingress, RequireProof: true, LeaseUntil: now.Unix() + 5}
		plan.Commands = append(plan.Commands, cmd)
		commit.Grants = append(commit.Grants, model.Hash(cmd.Sign(key)))
	}
	permit := authority.Permit{Group: model.Hash(commit), Plan: commit.Plan, Resources: commit.Resources, Atomic: plan.Decision.AtomicDigest, Trust: s.Trust, Until: now.Unix() + 4}.Sign(key)
	save := func(publish bool) {
		t.Helper()
		if err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
			policy, _, _ := sampleSchedule()
			tx.Put("routing/policy/"+domain, policy)
			tx.Put("plans/"+domain+plan.ID, plan)
			if publish {
				tx.Put("activation/"+domain+plan.ID, commit)
				tx.Put("atomic-live/"+domain+plan.ID, permit)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	save(false)
	project := func() (Snapshot, error) { return c.project(ctx, domain, plan.ID, "gw-b", "region-b") }
	if out, err := project(); err != nil || out.Until != 0 || out.Permit != nil {
		t.Fatal("unsafe preflight", err)
	}
	plan.State, plan.Applied = "VERIFYING", now.Unix()
	save(false)
	if _, err := project(); err == nil {
		t.Fatal("serving without permit")
	}
	save(true)
	if _, err := c.project(ctx, domain, plan.ID, "gw-c", "region-b"); err == nil {
		t.Fatal("wrong executor")
	}
	out, err := project()
	if err != nil || out.Until != permit.Until || out.Permit == nil || !out.Permit.Verify(pub) || *out.Permit != permit {
		t.Fatal("missing or unbounded permit", err)
	}
	for _, binding := range out.Bindings {
		if binding.Limit.Ingress != "gw-b" {
			t.Fatal("unrelated route")
		}
	}
	now = time.Unix(permit.Until, 0)
	if _, err := project(); err == nil {
		t.Fatal("expired permit")
	}
}
