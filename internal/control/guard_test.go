package control

import (
	"fmt"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/store"
	"slices"
	"testing"
	"time"

	"infershift/internal/planner"
	"infershift/internal/testutil"
)

func TestOversizedPlan(t *testing.T) {
	r := setup(t)
	b := r.b
	b.Policy.Revision++
	b.Snapshot.Revision++
	cl := b.Policy.Classes[0]
	cl.Demand, cl.Input, cl.Output, cl.RetryPermille = 1, 10, 1, 0
	b.Policy.Classes = []planner.Class{}
	for i := range 40 {
		cl.Name = fmt.Sprintf("class-%02d", i)
		b.Policy.Classes = append(b.Policy.Classes, cl)
	}
	if _, err := Publish(t.Context(), r.DB, b); err != nil {
		t.Fatal(err)
	}
	r.e = testutil.Bind(b, r.e)
	r.e.Demand = 40
	r.expectUnknown(t, "many", "cell-too-large")
}

func (r *rig) expectUnknown(t *testing.T, id, reason string) {
	t.Helper()
	ctx := t.Context()
	e := r.e
	e.RequestID = id
	if _, err := r.Evaluate(ctx, user("sre"), e); err != nil {
		t.Fatal(err)
	}
	pid, err := store.Get[string](ctx, r.DB, "decisions/team/chat-prod/"+id)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Compute(ctx, "team/chat-prod/"+pid); err != nil {
		t.Fatal(err)
	}
	p := r.load(t, id)
	if p.State != "UNKNOWN" || !slices.Contains(p.Decision.Reasons, reason) || p.Reserved {
		t.Fatalf("expected %s, got %v", reason, p.Decision)
	}
}

func TestWindowAlignment(t *testing.T) {
	r := setup(t)
	r.e.Horizon = 90
	r.expectUnknown(t, "edge", "guard-unavailable")
	r.e.Horizon = 300
	p := r.advance(t, r.propose(t, "short"), "APPROVE")
	r.now = r.now.Add(210 * time.Second)
	r.heartbeat(t)
	if _, err := r.Transition(t.Context(), user("executor"), p.ID, p.Version, transition(p, "RESERVE")); err == nil {
		t.Fatal("reserved an unusable plan")
	}
}

func TestRecoveredStopHigherTrust(t *testing.T) {
	r := setup(t)
	ctx := t.Context()
	p := r.advance(t, r.apply(t), "HOLD")
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	old := p.Commands[0]
	r.Trust++
	for _, g := range r.fleet.region {
		g.Trust++
	}
	p = r.advance(t, r.load(t, "first"), "COMPENSATE")
	if p.Commands[0].Trust != r.Trust || p.Commands[0].Seq <= old.Seq {
		t.Fatal("old stop instruction")
	}
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	if r.budget(t) == 0 {
		t.Fatal("early release")
	}
	for _, c := range p.Commands {
		l := c.Limits[0]
		if l.RPS != 0 {
			t.Fatal("expanded")
		}
		if err := r.fleet.region[c.Audience].Handle(ctx, gateway.Event{Pool: l.Pool, Class: l.Class, Plan: c.Plan, Action: "DRAIN", RequestID: model.NewID()}); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := r.d.Deliver(ctx, p.key()); err != nil {
			t.Fatal(err)
		}
	}
	if r.budget(t) != 0 || r.load(t, "first").State != "REVOKED" {
		t.Fatal("recovery not completed")
	}
}

func TestOldHold(t *testing.T) {
	r := setup(t)
	p := r.advance(t, r.apply(t), "HOLD")
	r.e.Mode = "Replay"
	for i := range 50 {
		r.now = r.now.Add(time.Second)
		r.propose(t, fmt.Sprintf("offline-%02d", i))
	}
	view, err := r.Overview(t.Context(), user("operator"))
	if err != nil || !slices.ContainsFunc(view.Plans, func(q Summary) bool { return q.ID == p.ID && q.State == "HOLD" }) {
		t.Fatal("missing reserved plan", err)
	}
}

func TestShadowRequiresStream(t *testing.T) {
	r := baseRig(t)
	r.e.Mode = "Shadow"
	r.expectUnknown(t, "shadow", "shadow-missing")
}

func TestShadowBindsSourceAndMaturity(t *testing.T) {
	r := setup(t)
	r.e.Mode = "Shadow"
	r.e.ShadowSource = "chat-b"
	sample := ShadowReport{RequestID: model.NewID(), Cluster: "chat-b", Generation: 2, Snapshot: r.e.Snapshot, End: r.now.Unix(), Watermark: r.now.Unix(), SourceDigest: model.Hash("journal"), Classes: []planner.ObservedLoad{{Class: "chat", Samples: 2700, Good: 2550, MaxInput: 4000, MaxOutput: 160}}}
	a := user("observer")
	other := a
	other.Subject = "other"
	if _, err := r.Shadow(t.Context(), other, sample); err == nil {
		t.Fatal("wrong source")
	}
	for range 2 {
		if _, err := r.Shadow(t.Context(), a, sample); err != nil {
			t.Fatal(err)
		}
	}
	p := r.propose(t, "shadow")
	proof, err := r.Evidence(t.Context(), a, p.Decision.Proof)
	if err != nil || proof.Shadow == nil || proof.Shadow.Classes[0].Good != 2550 || len(proof.Shadow.Comparison) != 1 || proof.Shadow.Comparison[0].Joint != 2550 {
		t.Fatal(proof, err)
	}
	r.now = r.now.Add(61 * time.Second)
	r.heartbeat(t)
	r.expectUnknown(t, "expired-shadow", "shadow-missing")
}
