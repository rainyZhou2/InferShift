package control

import (
	"context"
	"infershift/internal/authority"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/testutil"
	"infershift/internal/topology"
	"testing"
	"time"
)

func TestReviewDuplicateWindowDigest(t *testing.T) {
	r, p := managed(t)
	r.StrictObservations = true
	ctx := t.Context()
	r.attest(t, p)
	for _, act := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, act)
	}
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "managed")
	for i := range 2 {
		r.renewWindow(t, p)
		req, err := r.Requirements(ctx, user("observer"), p.ID)
		if err != nil {
			t.Fatal(err)
		}
		w := Window{Streams: []StreamRange{{Source: "client", Boot: "b", First: int64(i + 1), Last: int64(i + 1)}}, RequestID: model.NewID(), Digest: req.Digest, End: req.NextEnd, TTFT: 1, TPOT: 1, Mature: true, Healthy: true, Watermark: req.NextEnd, SourceDigest: model.Hash("fixed-source")}
		for _, k := range req.Groups {
			w.Groups = append(w.Groups, Group{Route: k, Samples: req.MinSamples, Delivered: req.MinSamples, Joint: req.MinSamples, TTFT: 1, TPOT: 1})
			w.Samples += req.MinSamples
		}
		w.Delivered = w.Samples
		if _, err = r.Observe(ctx, user("observer"), p.ID, w); err != nil {
			t.Fatal(err)
		}
		p = r.load(t, "managed")
		if i == 0 && (p.State != "VERIFYING" || p.Windows != 1) {
			t.Fatal("first window rejected", p.State)
		}
		t.Logf("end=%d same source digest state=%s count=%d", w.End, p.State, p.Windows)
	}
	if p.State != "HOLD" || p.Windows > 1 {
		t.Fatal(p.State)
	}
}
func strictFixture(t *testing.T, low bool) *rig {
	r := setup(t)
	r.StrictObservations = true
	b := r.b
	b.Policy.Revision++
	b.Snapshot.Revision++
	b.Policy.Observer = "observer"
	b.Policy.AllowStatic = true
	if low {
		b.Policy.Classes[0].Demand = 1
		b.Policy.Classes[0].RetryPermille = 0
		r.e.Demand = 1
	}
	if _, err := Publish(t.Context(), r.DB, b); err != nil {
		t.Fatal(err)
	}
	r.e = testutil.Bind(b, r.e)
	return r
}
func TestReviewTicketReuse(t *testing.T) {
	r := strictFixture(t, false)
	p := r.apply(t)
	c := p.Commands[0]
	g := r.fleet.region[c.Audience]
	l := c.Limits[0]
	e := gateway.Event{Pool: l.Pool, Class: l.Class, Plan: c.Plan, RequestID: "request-a"}
	for i, action := range []string{"START", "FINISH", "START", "FINISH"} {
		r.now = r.now.Add(time.Second)
		e.Action = action
		if err := g.Handle(t.Context(), e); (err != nil) != (i == 2) {
			t.Fatal(err)
		}
		receipt, err := g.Read(t.Context(), l)
		if err != nil {
			t.Fatal(err)
		}
		if i > 0 && receipt.Active != 0 {
			t.Fatal(receipt)
		}
		t.Logf("same request id action=%s active=%d", action, receipt.Active)
	}
}
func TestReviewWindowMinimum(t *testing.T) {
	r := strictFixture(t, true)
	r.expectUnknown(t, "min", "unreachable-samples")
}
func TestReviewTopologyRepublish(t *testing.T) {
	for _, changed := range []bool{false, true} {
		r := setup(t)
		ctx := t.Context()
		for n := 1; n <= 10; n++ {
			r.now = r.now.Add(time.Second)
			for _, p := range r.b.Snapshot.Pools {
				v := topology.Reading{RequestID: model.NewID(), Cluster: p.ID, Pool: p.ID, Generation: 2, Sequence: int64(n), Watermark: r.now.Unix(), Config: p.Config, Hardware: model.Hash(p), Resources: map[string]topology.Measurement{}, Edges: map[string][]string{}, Down: []string{}}
				for _, k := range p.Resources {
					x := r.b.Snapshot.Resources[k]
					v.Resources[k] = topology.Measurement{Capacity: x.Capacity, Protected: x.Protected, InFlight: x.Pending, Backlog: x.Backlog}
				}
				if changed && n%2 == 0 && p.ID == "chat-b" {
					v.Edges = map[string][]string{"tp-b": {"new-switch"}, "new-switch": {}}
					v.Down = []string{"new-switch"}
				}
				if _, err := r.RecordTopology(ctx, user("observer"), v); err != nil {
					t.Fatal(err)
				}
			}
			m, _, err := r.Current(ctx, user("sre"))
			if err != nil {
				t.Fatal(err)
			}
			v, err := r.Survey(ctx, user("sre"), SurveyChange{RequestID: model.NewID(), Action: "PREVIEW", Snapshot: m.Snapshot})
			if err != nil {
				t.Logf("down=%t round=%d preview=%v", changed, n, err)
				t.Fatal(err)
			}
			q, err := store.Get[proposed](ctx, r.DB, "proposal/team/chat-prod/"+v.Digest)
			if err != nil {
				t.Fatal(err)
			}
			base, err := r.DB.Get(ctx, "inputs/team/chat-prod/"+q.Snapshot.Baseline)
			if err != nil {
				t.Fatal(err)
			}
			_, err = r.Survey(ctx, user("approver"), SurveyChange{RequestID: model.NewID(), Action: "PUBLISH", Snapshot: m.Snapshot, Digest: v.Digest})
			t.Logf("down=%t round=%d previous_matches=%t baseline_found=%t publish=%v", changed, n, v.Snapshot == m.Snapshot, base.Revision != 0, err)
			if err != nil {
				t.Fatal(err)
			}
			if base.Revision == 0 || v.Snapshot != m.Snapshot {
				t.Fatal("baseline mismatch")
			}
			cap, err := r.Capacity(ctx, user("sre"))
			if err != nil {
				t.Fatal(err)
			}
			if (cap.Resources["p-b"].Free == 0) != (changed && n%2 == 0) {
				t.Fatal(cap)
			}
			t.Logf("excluded=%v state=%s p-b free=%d", v.Excluded, cap.State, cap.Resources["p-b"].Free)
		}
	}
}
func TestReviewDownOnStaticBaseline(t *testing.T) {
	r := strictFixture(t, false)
	ctx := t.Context()
	for _, p := range r.b.Snapshot.Pools {
		v := topology.Reading{RequestID: model.NewID(), Cluster: p.ID, Pool: p.ID, Generation: 2, Sequence: 1, Watermark: r.now.Unix(), Config: p.Config, Hardware: model.Hash(p), Resources: map[string]topology.Measurement{}, Edges: map[string][]string{}, Down: []string{}}
		for _, k := range p.Resources {
			x := r.b.Snapshot.Resources[k]
			v.Resources[k] = topology.Measurement{Capacity: x.Capacity, Protected: x.Protected, InFlight: x.Pending, Backlog: x.Backlog}
		}
		if p.ID == "chat-b" {
			v.Down = []string{"power-b"}
			v.Resources["p-b"] = topology.Measurement{Capacity: 0}
		}
		if _, err := r.RecordTopology(ctx, user("observer"), v); err != nil {
			t.Fatal(err)
		}
	}
	m, _, err := r.Current(ctx, user("sre"))
	if err != nil {
		t.Fatal(err)
	}
	preview, err := r.Survey(ctx, user("sre"), SurveyChange{RequestID: model.NewID(), Action: "PREVIEW", Snapshot: m.Snapshot})
	if err != nil {
		t.Fatal(err)
	}
	if len(preview.Excluded) == 0 {
		t.Fatal(preview)
	}
	r.expectUnknown(t, "down", "topology-pending")
}
func TestReviewStaleSnapshotAtOtherPartition(t *testing.T) {
	r := strictFixture(t, false)
	ctx := t.Context()
	p := r.apply(t)
	r.now = r.now.Add(65 * time.Second)
	if err := r.Watch(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "first")
	cmd := p.Commands[0]
	g := r.fleet.region[cmd.Audience]
	l := cmd.Limits[0]
	err := g.Handle(ctx, gateway.Event{Pool: l.Pool, Class: l.Class, Plan: cmd.Plan, RequestID: "aftergap", Action: "START"})
	t.Logf("control=%s zero-intent=%d dispatched=false external-gateway-START=%v old-grant-remaining-sec=%d", p.State, l.RPS, err, p.Expires-r.now.Unix())
	if p.State != "HOLD" || err == nil {
		t.Fatal("unexpected")
	}
}
func (f *fleet) Renew(ctx context.Context, l authority.Lease) (authority.Receipt, error) {
	return f.region[l.Ingress].Renew(ctx, l)
}
func TestRenewalCannotReviveExpiredGrant(t *testing.T) {
	r := strictFixture(t, false)
	p := r.apply(t)
	for range 3 {
		r.now = r.now.Add(4 * time.Second)
		if err := r.d.Monitor(t.Context(), p.key()); err != nil {
			t.Fatal(err)
		}
		if r.load(t, "first").State != "VERIFYING" {
			t.Fatal("lease not renewed")
		}
	}
	r.now = r.now.Add(9 * time.Second)
	if err := r.d.Monitor(t.Context(), p.key()); err != nil {
		t.Fatal(err)
	}
	if r.load(t, "first").State != "HOLD" {
		t.Fatal("lease revived")
	}
}
