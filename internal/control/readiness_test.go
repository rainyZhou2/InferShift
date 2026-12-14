package control

import (
	"testing"
	"time"
)

func TestReadinessDistinguishesInstalledAndServing(t *testing.T) {
	r, p := managed(t)
	ctx := t.Context()
	r.attest(t, p)
	for _, a := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, a)
	}
	r.now = r.now.Add(time.Second)
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	p = r.load(t, "managed")
	read := func() PlanCheck {
		t.Helper()
		v, err := r.Readiness(ctx, user("operator"), "")
		if err != nil || len(v.Plans) != 1 || v.Plans[0].ID != p.ID {
			t.Fatal(v, err)
		}
		return v.Plans[0]
	}
	if v := read(); v.Covered != 0 || v.ReadbackSec != 1 || v.Window != "MISSING" {
		t.Fatal(v)
	}
	r.attest(t, p)
	if v := read(); v.Covered != v.Routes || v.Routes == 0 {
		t.Fatal(v)
	}
	r.now = r.now.Add(10 * time.Second)
	if v := read(); v.Covered != 0 {
		t.Fatal(v)
	}
}
func TestReadinessExternalAndHoldUnconfirmed(t *testing.T) {
	r := setup(t)
	p := r.apply(t)
	ctx := t.Context()
	v, err := r.Readiness(ctx, user("operator"), "")
	if err != nil || len(v.Plans) != 1 || v.Plans[0].Covered != 0 || v.Plans[0].Regional {
		t.Fatal(v, err)
	}
	p = r.advance(t, p, "HOLD")
	r.now = r.now.Add(30 * time.Second)
	v, err = r.Readiness(ctx, user("operator"), "")
	if err != nil || v.Plans[0].State != "HOLD" || v.Plans[0].AgeSec != 30 {
		t.Fatal(v, err)
	}
	if _, err := r.ProtectiveReadback(ctx, user("operator"), p.ID, p.Operation, "HOLD", p.Version); err != nil {
		t.Fatal(err)
	}
	if err := r.d.Deliver(ctx, p.key()); err != nil {
		t.Fatal(err)
	}
	if digest, err := r.ProtectiveReadback(ctx, user("operator"), p.ID, p.Operation, "HOLD", p.Version); err != nil || digest == "" {
		t.Fatal(digest, err)
	}
}
