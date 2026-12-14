package control

import (
	"infershift/internal/model"
	"testing"
	"time"
)

func TestUpstreamRequiresWholeLiveGroup(t *testing.T) {
	r, p := managedEdge(t, "front")
	r.StrictObservations = true
	ctx := t.Context()
	a := user("executor")
	a.Subject = "front"
	read := func(want bool) {
		t.Helper()
		v, e := r.Upstream(ctx, a, "gw-b")
		if (e == nil) != want || want && (v.Plan != model.Hash(p.Decision) || v.Until != r.now.Unix()+8 || len(v.Limits) != 2) {
			t.Fatalf("active=%t view=%+v err=%v", want, v, e)
		}
	}
	read(false)
	r.attest(t, p)
	for _, op := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, op)
	}
	read(false)
	if e := r.d.Deliver(ctx, p.key()); e != nil {
		t.Fatal(e)
	}
	p = r.load(t, "managed")
	read(false)
	r.attest(t, p)
	read(true)
	if _, err := r.Upstream(ctx, user("executor"), "gw-b"); err == nil {
		t.Fatal("wrong identity")
	}
	r.now = r.now.Add(8 * time.Second)
	read(false)
	r.attest(t, p)
	read(false)
}
