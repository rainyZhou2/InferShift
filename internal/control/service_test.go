package control

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

type fleet struct {
	region map[string]*gateway.Gateway
	drop   atomic.Bool
}

func (f *fleet) Install(ctx context.Context, g authority.Grant) (authority.Receipt, error) {
	r, err := f.region[g.Audience].Install(ctx, g)
	if f.drop.Swap(false) {
		return r, errors.New("lost acknowledgement")
	}
	return r, err
}

func (f *fleet) Read(ctx context.Context, l model.Limit) (authority.Receipt, error) {
	return f.region[l.Ingress].Read(ctx, l)
}

type rig struct {
	*Service
	d     Dispatcher
	fleet *fleet
	now   time.Time
	b     planner.Bundle
	e     model.Evaluation
}

func user(role string) Identity { return Identity{"team", "chat-prod", role, role} }
func setup(t *testing.T) *rig {
	r := baseRig(t)
	r.enroll(t)
	return r
}

func baseRig(t *testing.T) *rig {
	t.Helper()
	b, e := testutil.Fixture(t)
	b.Policy.Guarded = true
	e.Mode = "Guarded"
	r := &rig{now: time.Unix(b.Snapshot.AsOf, 0), b: b, e: testutil.Bind(b, e), fleet: &fleet{region: map[string]*gateway.Gateway{}}}
	r.Service = &Service{DB: &testutil.Memory{}, Now: func() time.Time { return r.now }, Guarded: true, Trust: 1, Issuer: "issuer", KeyID: "active"}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	r.d = Dispatcher{Service: r.Service, Key: key, Endpoint: r.fleet}
	for _, p := range b.Snapshot.Pools {
		r.fleet.region[p.Ingress] = &gateway.Gateway{Enabled: true, DB: &testutil.Memory{}, Now: r.Now, Audience: p.Ingress, Issuer: "issuer", Trust: 1, Keys: map[string]ed25519.PublicKey{"active": pub}, Routes: map[string]gateway.Route{p.Ingress + "/" + p.ID + "/chat": {Scope: e.Scope, Config: p.Config, MaxRPS: 200, MaxInFlight: 1000}}}
	}
	if _, err := Publish(t.Context(), r.DB, b); err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *rig) load(t *testing.T, request string) Plan {
	t.Helper()
	p, err := r.Decision(t.Context(), user("sre"), request)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func (r *rig) propose(t *testing.T, id string) Plan {
	t.Helper()
	e := r.e
	e.RequestID = id
	op, err := r.Evaluate(t.Context(), user("sre"), e)
	if err != nil || op.State != "PENDING" {
		t.Fatal(op, err)
	}
	pid, err := store.Get[string](t.Context(), r.DB, "decisions/team/chat-prod/"+id)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Compute(t.Context(), "team/chat-prod/"+pid); err != nil {
		t.Fatal(err)
	}
	p := r.load(t, id)
	if p.State != "PROPOSED" {
		t.Fatal(p.Decision)
	}
	return p
}

func transition(p Plan, action string) model.Transition {
	return model.Transition{RequestID: model.NewID(), Action: action, Digest: model.Hash(p.Decision), Evidence: p.Decision.Proof}
}

func (r *rig) advance(t *testing.T, p Plan, action string) Plan {
	t.Helper()
	actor := user("executor")
	if action == "APPROVE" {
		actor = user("approver")
	}
	tr := transition(p, action)
	op, err := r.Transition(t.Context(), actor, p.ID, p.Version, tr)
	if err != nil {
		t.Fatal(action, err)
	}
	retry, err := r.Transition(t.Context(), actor, p.ID, p.Version, tr)
	if err != nil || op != retry {
		t.Fatal("retry", op, retry, err)
	}
	return r.load(t, p.Request.RequestID)
}

func (r *rig) apply(t *testing.T) Plan {
	p := r.propose(t, "first")
	for _, action := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, action)
	}
	if err := r.d.Deliver(t.Context(), p.key()); err != nil {
		t.Fatal(err)
	}
	return r.load(t, "first")
}

func (r *rig) budget(t *testing.T) int64 {
	b, err := store.Get[planner.Budget](t.Context(), r.DB, "ledger/backbone")
	if err != nil {
		t.Fatal(err)
	}
	return b.Used
}

func TestLifecycle(t *testing.T) {
	ctx := t.Context()
	r := setup(t)
	p := r.apply(t)
	if p.State != "VERIFYING" {
		t.Fatal(p.State)
	}
	for i := 1; i <= 3; i++ {
		r.now = r.now.Add(30 * time.Second)
		r.heartbeat(t)
		w := Window{
			RequestID: model.NewID(),
			Digest:    model.Hash(p.Decision),
			End:       r.now.Unix(),
			Samples:   100,
			Delivered: 100,
			Mature:    true,
			Healthy:   true,
			TTFT:      900,
			TPOT:      50,
		}
		op, err := r.Observe(ctx, user("observer"), p.ID, w)
		if err != nil || i < 3 && op.State == "COMMITTED" {
			t.Fatal(op, err)
		}
	}
	p = r.load(t, "first")
	if p.State != "COMMITTED" {
		t.Fatal(p.State)
	}
	old := p.Commands[0].Sign(r.d.Key)
	l := old.Limits[0]
	g := r.fleet.region[l.Ingress]
	event := gateway.Event{Pool: l.Pool, Class: l.Class, Plan: old.Plan, RequestID: "active", Action: "START"}
	if err := g.Handle(ctx, event); err != nil {
		t.Fatal(err)
	}
	other := replicaOf(g)
	if err := other.Handle(ctx, event); err == nil {
		t.Fatal("second replica admitted duplicate")
	}
	p = r.advance(t, p, "REVOKE")
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	if r.budget(t) == 0 {
		t.Fatal("released on receipt alone")
	}
	if _, err := other.Install(ctx, old); err == nil {
		t.Fatal("old epoch accepted")
	}
	event.Action = "DRAIN"
	if err := g.Handle(ctx, event); err == nil {
		t.Fatal("drain with active request")
	}
	event.Action = "FINISH"
	if err := g.Handle(ctx, event); err != nil {
		t.Fatal(err)
	}
	for _, cmd := range p.Commands {
		l := cmd.Limits[0]
		if err := r.fleet.region[l.Ingress].Handle(ctx, gateway.Event{Pool: l.Pool, Class: l.Class, Action: "DRAIN", Plan: cmd.Plan, RequestID: "drained"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	if r.load(t, "first").State != "REVOKED" || r.budget(t) != 0 {
		t.Fatal("drain failed")
	}
	if _, err := g.Install(ctx, old); err == nil {
		t.Fatal("stale replay")
	}
}

func TestLostAckAndExpiry(t *testing.T) {
	for _, tc := range []string{"lost", "expiry", "quality", "drift"} {
		t.Run(tc, func(t *testing.T) {
			r := setup(t)
			r.fleet.drop.Store(tc == "lost")
			p := r.apply(t)
			switch tc {
			case "expiry":
				r.now = r.now.Add(301 * time.Second)
				l := p.Commands[0].Limits[0]
				if err := r.fleet.region[l.Ingress].Handle(t.Context(), gateway.Event{Pool: l.Pool, Class: l.Class, Action: "START", RequestID: "late", Plan: p.Commands[0].Plan}); err == nil {
					t.Fatal("expired grant")
				}
			case "quality":
				r.now = r.now.Add(30 * time.Second)
				if _, err := r.Observe(t.Context(), user("observer"), p.ID, Window{RequestID: "bad", End: r.now.Unix(), Digest: model.Hash(p.Decision)}); err != nil {
					t.Fatal(err)
				}
			case "drift":
				r.b.Snapshot.Revision++
				if _, err := Publish(t.Context(), r.DB, r.b); err != nil {
					t.Fatal(err)
				}
			}
			if err := r.Watch(t.Context(), p.key()); err != nil {
				t.Fatal(err)
			}
			if err := r.d.Deliver(t.Context(), p.key()); err != nil {
				t.Fatal(err)
			}
			p = r.load(t, "first")
			if p.State != "HOLD" || r.budget(t) == 0 {
				t.Fatal("uncertain grant released")
			}
			for _, cmd := range p.Commands {
				if cmd.Limits[0].RPS != 0 {
					t.Fatal("positive hold")
				}
			}
		})
	}
}

func TestRaceAndIsolation(t *testing.T) {
	ctx := t.Context()
	r := setup(t)
	var wg sync.WaitGroup
	ops := make(chan string, 32)
	for range 32 {
		wg.Go(func() {
			op, err := r.Evaluate(ctx, user("sre"), r.e)
			if err != nil {
				t.Error(err)
			}
			ops <- op.ID
		})
	}
	wg.Wait()
	close(ops)
	id := <-ops
	for op := range ops {
		if id != op {
			t.Fatal("duplicate receipt")
		}
	}
	a := user("sre")
	a.Tenant = "other"
	if _, err := r.Operation(ctx, a, id); !errors.Is(err, store.Missing) {
		t.Fatal("cross-tenant read")
	}
	e := r.e
	e.Seed++
	if _, err := r.Evaluate(ctx, user("sre"), e); err == nil {
		t.Fatal("reused request")
	}
	p := r.propose(t, "one")
	q := r.propose(t, "two")
	actor := user("approver")
	actor.Subject = p.Requester
	if _, err := r.Transition(ctx, actor, p.ID, p.Version, transition(p, "APPROVE")); err == nil {
		t.Fatal("self approval")
	}
	if _, err := r.Transition(ctx, user("approver"), p.ID, p.Version-1, transition(p, "APPROVE")); err == nil {
		t.Fatal("stale approval")
	}
	p = r.advance(t, p, "APPROVE")
	q = r.advance(t, q, "APPROVE")
	errs := make(chan error, 2)
	for _, candidate := range []Plan{p, q} {
		wg.Go(func() {
			_, err := r.Transition(ctx, user("executor"), candidate.ID, candidate.Version, transition(candidate, "RESERVE"))
			errs <- err
		})
	}
	wg.Wait()
	if (<-errs == nil) == (<-errs == nil) || r.budget(t) != 1044000000 {
		t.Fatal("double reservation")
	}
}

func TestGrantTrustAndFreeze(t *testing.T) {
	r := setup(t)
	p := r.apply(t)
	g := r.fleet.region[p.Commands[0].Audience]
	original := p.Commands[0].Sign(r.d.Key)
	broken := p.Commands[0]
	broken.Config = "bad"
	bad := broken.Sign(r.d.Key)
	bad.Signature = original.Signature
	if _, err := g.Install(t.Context(), bad); err == nil {
		t.Fatal("tampered signature")
	}
	broken = p.Commands[0]
	broken.ID = "different"
	if _, err := g.Install(t.Context(), broken.Sign(r.d.Key)); err == nil {
		t.Fatal("fence conflict")
	}
	receipt, err := g.Read(t.Context(), original.Limits[0])
	if err != nil || !receipt.Frozen {
		t.Fatal("expected freeze")
	}
	g.Trust++
	if _, err := g.Install(t.Context(), original); err == nil {
		t.Fatal("previous root")
	}
}

func TestMonitorAndSharedLimits(t *testing.T) {
	r := setup(t)
	plan := r.apply(t)
	grant := plan.Commands[0]
	l := grant.Limits[0]
	region := r.fleet.region[l.Ingress]
	replica := replicaOf(region)
	ctx := t.Context()
	event := gateway.Event{Pool: l.Pool, Class: l.Class, Plan: grant.Plan, RequestID: "first", Action: "START"}
	if err := region.Handle(ctx, event); err != nil {
		t.Fatal(err)
	}
	event.RequestID = "second"
	if err := replica.Handle(ctx, event); err == nil || err.Error() != "rate-limit" {
		t.Fatal("replica multiplied rate", err)
	}
	event.Action = "RETRY"
	if err := replica.Handle(ctx, event); err != nil {
		t.Fatal(err)
	}
	event.RequestID = "third"
	if err := region.Handle(ctx, event); err == nil {
		t.Fatal("replica multiplied retry allowance")
	}
	event.Action = "FREEZE"
	if err := region.Handle(ctx, event); err != nil {
		t.Fatal(err)
	}
	if err := r.d.Monitor(ctx, plan.key()); err != nil {
		t.Fatal(err)
	}
	if r.load(t, "first").State != "HOLD" || r.budget(t) == 0 {
		t.Fatal("drift not preserved")
	}
}

func TestInputAndModeGuards(t *testing.T) {
	r := setup(t)
	r.Guarded = false
	if _, err := r.Evaluate(t.Context(), user("sre"), r.e); err == nil {
		t.Fatal("guard disabled")
	}
	r.e.Mode = "Advisory"
	p := r.propose(t, "advice")
	if _, err := r.Transition(t.Context(), user("approver"), p.ID, p.Version, transition(p, "APPROVE")); err == nil {
		t.Fatal("advice approved")
	}
	b := r.b
	b.Tenant = "another"
	if _, err := Publish(t.Context(), r.DB, b); err == nil {
		t.Fatal("shared scope owner")
	}
	b = r.b
	b.Policy.MinSamples++
	if _, err := Publish(t.Context(), r.DB, b); err == nil {
		t.Fatal("policy version reuse")
	}
}

func TestCrossScopeBudgetConflict(t *testing.T) {
	r := setup(t)
	first := r.propose(t, "first")
	first = r.advance(t, first, "APPROVE")
	second := setup(t)
	second.DB = r.DB
	second.b.Scope = "other"
	second.enroll(t)
	second.e = testutil.Bind(second.b, second.e)
	if _, err := Publish(t.Context(), r.DB, second.b); err != nil {
		t.Fatal(err)
	}
	actor := user("sre")
	actor.Scope = "other"
	if _, err := second.Evaluate(t.Context(), actor, second.e); err != nil {
		t.Fatal(err)
	}
	pid, err := store.Get[string](t.Context(), r.DB, "decisions/"+actor.domain()+second.e.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Compute(t.Context(), actor.domain()+pid); err != nil {
		t.Fatal(err)
	}
	p, err := r.Decision(t.Context(), actor, second.e.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	actor.Role = "approver"
	actor.Subject = "approver"
	op, err := r.Transition(t.Context(), actor, p.ID, p.Version, transition(p, "APPROVE"))
	if err != nil {
		t.Fatal(err)
	}
	r.advance(t, first, "RESERVE")
	actor.Role = "executor"
	actor.Subject = "executor"
	if _, err := second.Transition(t.Context(), actor, p.ID, op.Version, transition(p, "RESERVE")); err == nil || err.Error() != "budget-conflict" {
		t.Fatal(err)
	}
}

func replicaOf(g *gateway.Gateway) *gateway.Gateway {
	return &gateway.Gateway{RequireLease: g.RequireLease, Enabled: g.Enabled, DB: g.DB, Issuer: g.Issuer, Audience: g.Audience, Keys: g.Keys, Trust: g.Trust, Routes: g.Routes, Now: g.Now, Skew: g.Skew}
}
