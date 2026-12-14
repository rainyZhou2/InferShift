package routing

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"infershift/internal/model"
)

type samples [10001]int

func (s *samples) observe(t time.Time) {
	elapsed := time.Since(t)
	s[min(10000, (elapsed+time.Microsecond-1).Microseconds())]++
}
func (s *samples) report(b *testing.B) {
	for _, p := range []int{95, 99} {
		rank := (b.N*p + 99) / 100
		for i, n := range s {
			rank -= n
			if rank <= 0 {
				b.ReportMetric(float64(i), fmt.Sprintf("p%d-us", p))
				break
			}
		}
	}
}

func BenchmarkRegionalSelect32(b *testing.B) {
	policy, q, nodes := sampleSchedule()
	policy.Sites = nil
	s := Snapshot{}
	p := Plane{cfg: Regional{Ingress: "local", Backends: map[string]Backend{}}, scheduler: NewScheduler()}
	c := Client{Class: "interactive", Version: "v1", Model: "chat", Origin: "c-0", Mode: "unified"}
	q.Origin = c.Origin
	for i := range 32 {
		id := fmt.Sprintf("c-%d", i)
		n := nodes[0]
		n.ID, n.Cluster, n.Pool = id, id, id
		n.Active = int64(i)
		s.Nodes = append(s.Nodes, n)
		s.Bindings = append(s.Bindings, Binding{Limit: model.Limit{Pool: id, Class: c.Class, Ingress: p.cfg.Ingress}, Model: n.Model, Config: "base", Zone: n.Zone, Input: 512, Output: 128})
		policy.Sites = append(policy.Sites, Site{Cluster: id, Zone: n.Zone, Cloud: "private", RTTms: 1, MicrosPerK: 10})
		p.cfg.Backends[id] = Backend{Cluster: id, Pool: id, Revision: 1, Version: n.Version, Stage: n.Stage, Model: n.Model, Engine: n.Engine, Config: "base"}
	}
	for _, session := range []string{"", "affinity"} {
		name := "score"
		if session != "" {
			name = "session"
		}
		b.Run(name, func(b *testing.B) {
			var hist samples
			b.ReportAllocs()
			for b.Loop() {
				before := time.Now()
				eligible, priority := p.candidates(&s, c, q, 100)
				q.Priority = priority
				paths := p.selectPaths(policy, q, eligible, c, 100, session)
				hist.observe(before)
				if len(paths) != 32 {
					b.Fatal("path missing")
				}
			}
			hist.report(b)
		})
	}
}

func BenchmarkRegionalPrepareChat(b *testing.B) {
	for _, managed := range []bool{false, true} {
		b.Run(fmt.Sprintf("managed=%t", managed), func(b *testing.B) {
			p, g, snap := chatFixture(b, "vllm", func(r *http.Request) (*http.Response, error) {
				if r.URL.Path != "/tokenize" {
					b.Fatal(r.URL)
				}
				return chatTokens(), nil
			})
			if managed {
				for route, bound := range g.Routes {
					bound.RequireProof = true
					g.Routes[route] = bound
				}
				p.cfg.Managed = true
				snap.Trust = 1
				if err := p.Apply(b.Context(), snap); err != nil {
					b.Fatal(err)
				}
			}
			var hist samples
			b.ReportAllocs()
			for b.Loop() {
				before := time.Now()
				r := httptest.NewRequest("POST", chatURL, strings.NewReader(toolChat))
				r.Header.Set("Content-Type", "application/json")
				got, _, _, err := p.decode(b.Context(), httptest.NewRecorder(), r, "bench", subjectURI)
				hist.observe(before)
				if err != nil || got.chat == nil || got.chat.input != 3 {
					b.Fatal(err)
				}
			}
			hist.report(b)
		})
	}
}

func BenchmarkRegionalVerifiedPath(b *testing.B) {
	for _, atomic := range []bool{false, true} {
		b.Run(fmt.Sprintf("atomic=%t", atomic), func(b *testing.B) {
			p, _, s, _ := leasedRegional(b, roundTrip(nil), atomic)
			if err := p.Apply(b.Context(), s); err != nil {
				b.Fatal(err)
			}
			snapshot := p.state.Load()
			path := Path{Target: s.Nodes[0].ID, Pool: s.Nodes[0].Pool}
			var hist samples
			b.ReportAllocs()
			for b.Loop() {
				before := time.Now()
				if err := p.verifiedPath(b.Context(), snapshot, path); err != nil {
					b.Fatal(err)
				}
				hist.observe(before)
			}
			hist.report(b)
		})
	}
}
