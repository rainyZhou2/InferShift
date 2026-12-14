package routing

import (
	"fmt"
	"slices"
	"testing"
)

func TestCohorts(t *testing.T) {
	_, q, nodes := sampleSchedule()
	a := nodes[0]
	a.Weight = 90
	b := a
	b.ID = "other"
	b.Weight = 10
	b.Version = "v2"
	nodes = []Node{a, b}
	client := Client{Class: "interactive", Model: q.Model, Version: a.Version, Versions: []string{b.Version}, Cohort: "wave"}
	n := 0
	for i := range 10000 {
		q.RequestID = fmt.Sprintf("request-%d", i)
		chosen := cohort(nodes, client, q)
		slices.Reverse(nodes)
		retry := cohort(nodes, client, q)
		if len(chosen) != 1 || len(retry) != 1 || chosen[0].ID != retry[0].ID {
			t.Fatal("unstable bucket")
		}
		if chosen[0].ID == b.ID {
			n++
		}
	}
	if n < 880 || n > 1120 {
		t.Fatalf("10%% canary served %d", n)
	}
	if got := cohort([]Node{b}, client, q); len(got) != 0 {
		t.Fatal("missing primary must block group")
	}
}
func TestDryRunRequiresEveryRoute(t *testing.T) {
	p, _, s := regionalFixture(t, roundTrip(nil), false)
	if _, err := p.preflight(&s); err != nil {
		t.Fatal(err)
	}
	ep := p.cfg.Backends["east"]
	ep.Revision++
	p.cfg.Backends["east"] = ep
	if _, err := p.preflight(&s); err == nil {
		t.Fatal("drift")
	}
	delete(p.cfg.Backends, "east")
	if _, err := p.preflight(&s); err == nil {
		t.Fatal("missing backend")
	}
}
