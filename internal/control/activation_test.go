package control

import (
	"infershift/internal/gateway"
	"infershift/internal/model"
	"testing"
)

func TestUncommittedGroupCannotServe(t *testing.T) {
	r := strictFixture(t, false)
	p := r.propose(t, "pending")
	for _, action := range []string{"APPROVE", "RESERVE", "APPLY"} {
		p = r.advance(t, p, action)
	}
	grants, err := r.d.authorize(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	first := grants[0]
	g := r.fleet.region[first.Audience]
	if _, err = g.Install(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	l := first.Limits[0]
	q := gateway.Event{Plan: first.Plan, Pool: l.Pool, Class: l.Class, Action: "START", RequestID: model.NewID()}
	if err := g.Handle(t.Context(), q); err == nil {
		t.Fatal("partial install admitted traffic")
	}
	if err := r.d.Deliver(t.Context(), p.key()); err != nil {
		t.Fatal(err)
	}
	if err := g.Handle(t.Context(), q); err != nil {
		t.Fatal(err)
	}
}
