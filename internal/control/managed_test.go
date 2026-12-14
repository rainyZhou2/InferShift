package control

import (
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"testing"
	"time"
)

func managed(t *testing.T) (*rig, Plan) { return managedEdge(t, "") }
func managedEdge(t *testing.T, upstream string) (*rig, Plan) {
	r := setup(t)
	b := r.b
	b.Snapshot.Revision++
	b.Policy.Revision++
	b.Policy.Upstream = upstream
	b.Policy.Regional = map[string]string{}
	b.Policy.Observer = "observer"
	b.Policy.AllowStatic = true
	for _, pool := range b.Snapshot.Pools {
		b.Policy.Regional[pool.Ingress] = "executor"
		g := r.fleet.region[pool.Ingress]
		for k, v := range g.Routes {
			v.RequireProof = true
			g.Routes[k] = v
		}
	}
	if _, err := Publish(t.Context(), r.DB, b); err != nil {
		t.Fatal(err)
	}
	r.e = testutil.Bind(b, r.e)
	r.ValidateTargets = func(tx *store.Tx, d string, v map[string]map[string]int64, now int64) error { return nil }
	if err := store.Update(t.Context(), r.DB, func(tx *store.Tx) error {
		tx.Put("routing/policy/team/chat-prod/", map[string]int{"Version": 1})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	p := r.propose(t, "managed")
	if _, err := r.Transition(t.Context(), user("approver"), p.ID, p.Version, transition(p, "APPROVE")); err == nil {
		t.Fatal("approved without path evidence")
	}
	return r, p
}
func (r *rig) attest(t *testing.T, p Plan) {
	for ingress := range p.Policy.Regional {
		v := PathReport{Ingress: ingress, Policy: 1, Plan: model.Hash(p.Decision), At: r.now.Unix(), Serving: p.Applied > 0, Targets: map[string]map[string]int64{}}
		for _, l := range p.Decision.Steps[0].Limits {
			if l.Ingress == ingress {
				v.Targets[l.Pool] = map[string]int64{l.Pool: 1}
				v.Routes = append(v.Routes, l.Route())
			}
		}
		if len(v.Routes) > 0 {
			if err := r.ReportPaths(t.Context(), user("executor"), p.ID, v); err != nil {
				t.Fatal(err)
			}
		}
	}
}
func TestManagedPlan(t *testing.T) {
	r, p := managed(t)
	ctx := t.Context()
	r.attest(t, p)
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "managed")
	for range 3 {
		r.now = r.now.Add(30 * time.Second)
		r.heartbeat(t)
		r.attest(t, p)
		req, err := r.Requirements(ctx, user("observer"), p.ID)
		if err != nil {
			t.Fatal(err)
		}
		w := Window{RequestID: model.NewID(), Digest: req.Digest, End: req.NextEnd, TTFT: 1, TPOT: 1, Mature: true, Healthy: true, Watermark: req.NextEnd, SourceDigest: model.Hash(req)}
		for _, k := range req.Groups {
			w.Groups = append(w.Groups, Group{Route: k, Samples: req.MinSamples, Delivered: req.MinSamples, Joint: req.MinSamples, TTFT: 1, TPOT: 1})
			w.Samples += req.MinSamples
		}
		w.Delivered = w.Samples
		if _, err = r.Observe(ctx, user("observer"), p.ID, w); err != nil {
			t.Fatal(err)
		}
		p = r.load(t, "managed")
	}
	if p.State != "COMMITTED" {
		t.Fatal(p.State)
	}
	p = r.advance(t, p, "REVOKE")
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	r.now = r.now.Add(2 * time.Second)
	for _, c := range p.Commands {
		g := r.fleet.region[c.Audience]
		l := c.Limits[0]
		d := gateway.DrainProof{Route: l.Route(), Plan: c.Plan, GrantID: c.ID, Watermark: r.now.Unix(), SourceDigest: model.Hash(c)}
		d.KV = 1
		if err := g.Reconcile(ctx, d); err == nil {
			t.Fatal("released stale KV")
		}
		d.KV = 0
		for range 2 {
			if err := g.Reconcile(ctx, d); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	if r.load(t, "managed").State != "REVOKED" || r.budget(t) != 0 {
		t.Fatal("not released")
	}
}
