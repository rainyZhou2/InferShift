package routing

import (
	"context"
	"net/http"
	"testing"
)

func TestReadinessBeforeStart(t *testing.T) {
	for _, fault := range []string{"unreachable", "cold", "stale", "ambiguous", "all", "limited", "after-start"} {
		t.Run(fault, func(t *testing.T) {
			calls := []string{}
			p, g, s := regionalFixture(t, func(r *http.Request) (*http.Response, error) {
				if r.Method == "POST" {
					calls = append(calls, r.URL.Host)
					if fault == "after-start" {
						return nil, context.DeadlineExceeded
					}
					return response(`{"choices":[{"text":"ok","finish_reason":"stop"}]}`), nil
				}
				if r.URL.Path != "/health" || r.Body != nil || r.Header.Get("Authorization") != "" {
					t.Fatal("invalid readiness request")
				}
				resp := response("")
				resp.Header.Set("X-Model-Version", "v1")
				resp.Header.Set("X-Deployment-Revision", "1")
				resp.Header.Set("X-InferShift-Warm", "ready")
				if r.URL.Host == "east.test" || fault == "all" {
					switch fault {
					case "unreachable", "limited":
						return nil, context.DeadlineExceeded
					case "cold", "all":
						resp.StatusCode = 503
					case "stale":
						resp.Header.Set("X-Deployment-Revision", "2")
					case "ambiguous":
						resp.Header.Add("X-InferShift-Warm", "ready")
					}
				}
				return resp, nil
			}, false)
			p.cfg.ReadinessTimeoutMS = 200
			if fault == "limited" {
				c := p.cfg.Clients["spiffe://service/tenant"]
				c.MaxPools = 1
				p.cfg.Clients["spiffe://service/tenant"] = c
			}
			w := infer(p, "first")
			a, err := g.Read(t.Context(), s.Bindings[0].Limit)
			if err != nil {
				t.Fatal(err)
			}
			switch fault {
			case "all", "limited":
				if w.Code != 503 || len(calls) != 0 || a.Accepted != 0 {
					t.Fatal(w.Code, calls, a)
				}
				if pending, err := p.pending(t.Context(), ""); err != nil || len(pending.Rows) != 0 {
					t.Fatal("uncharged request held")
				}
			case "after-start":
				if w.Code != 502 || len(calls) != 1 || a.Active != 1 || infer(p, "first").Code != 202 {
					t.Fatal(w.Code, calls, a)
				}
				if infer(p, "second").Code != 502 || len(calls) != 2 || calls[1] != "west.test" {
					t.Fatal(calls)
				}
				p.recordHealth(Path{Target: "east"}, true)
				if p.breakers["east"].OpenUntil <= p.now().Unix() {
					t.Fatal("late success bypassed cooldown")
				}
			default:
				if w.Code != 200 || len(calls) != 1 || calls[0] != "west.test" || a.Accepted != 0 {
					t.Fatal(w.Code, calls, a)
				}
				if infer(p, "first").Code != 202 || len(calls) != 1 {
					t.Fatal("duplicate generation")
				}
				b, err := g.Read(t.Context(), s.Bindings[1].Limit)
				if err != nil || b.Completed != 1 || b.Active != 0 {
					t.Fatal(b, err)
				}
			}
		})
	}
}
