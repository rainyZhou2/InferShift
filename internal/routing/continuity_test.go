package routing

import (
	"net/http"
	"testing"
)

func TestExecutionPreflightMismatch(t *testing.T) {
	p, _, s := regionalFixture(t, roundTrip(nil), true)
	key := "spiffe://service/tenant"
	c := p.cfg.Clients[key]
	c.Mode = "split"
	c.Versions = []string{"v2"}
	c.Cohort = "wave"
	p.cfg.Clients[key] = c
	for i := 0; i < 2; i++ {
		s.Nodes[i].Weight = []int64{90, 50}[i]
		n := s.Nodes[i]
		ep := p.cfg.Backends[n.ID]
		n.Version = "v2"
		n.ID += "-canary"
		n.Weight = 100 - n.Weight
		ep.URL = "https://" + n.ID + ".test"
		ep.Version = "v2"
		p.cfg.Backends[n.ID] = ep
		s.Nodes = append(s.Nodes, n)
	}
	if !p.cfg.valid() {
		t.Fatal("invalid fixture")
	}
	if _, err := p.preflight(&s); err == nil {
		t.Fatal("incompatible stage buckets")
	}
	s.Nodes[1].Weight = 90
	s.Nodes[3].Weight = 10
	if _, err := p.preflight(&s); err != nil {
		t.Fatal(err)
	}
}
func TestExecutionWrongModel(t *testing.T) {
	p, g, s := regionalFixture(t, func(*http.Request) (*http.Response, error) {
		return response(`{"model":"unrelated","choices":[{"text":"other","finish_reason":"stop"}]}`), nil
	}, false)
	w := infer(p, "wrong-model")
	rec, err := g.Read(t.Context(), s.Bindings[0].Limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("requested chat, got HTTP %d %s gateway active=%d", w.Code, w.Body.String(), rec.Active)
	if w.Code != 502 || rec.Active != 1 {
		t.Fatal("wrong model accepted")
	}
}
