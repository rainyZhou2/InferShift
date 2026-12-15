package routing

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/control"
	"infershift/internal/gateway"
	"infershift/internal/model"
)

func followSource(t *testing.T, snap *Snapshot, report *control.PathReport) Remote {
	t.Helper()
	return Remote{Control: "https://control.test", Token: func() (string, error) { return "token", nil }, Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		if req.Header.Get("Authorization") != "Bearer token" {
			t.Fatal("missing executor token")
		}
		if req.Method == "GET" && req.URL.RequestURI() == "/v1/routing/snapshot/follow?ingress=local" {
			return response(string(model.Canonical(snap))), nil
		}
		if req.Method != "POST" || req.URL.Path != "/v1/routing/paths/"+snap.PlanID {
			t.Fatal(req.URL)
		}
		raw, err := io.ReadAll(req.Body)
		*report = control.PathReport{}
		if err != nil || model.Decode(raw, report) != nil {
			t.Fatal("bad path evidence", err)
		}
		return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
	})}
}

func TestFollowLocalOutageAcrossSignedRenewals(t *testing.T) {
	ctx := t.Context()
	cold, sent := false, ""
	p, g, s, key := leasedRegional(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/health" {
			if cold && r.URL.Host == "east.test" {
				return nil, context.DeadlineExceeded
			}
			resp := chatResponse("")
			resp.Header.Set("X-InferShift-Warm", "ready")
			return resp, nil
		}
		sent = r.URL.Host
		return response(`{"choices":[{"text":"ok","finish_reason":"stop"}]}`), nil
	}, true)
	p.cfg.PlanID, p.cfg.Managed, p.cfg.ReadinessTimeoutMS = "follow", false, 100
	now := int64(100)
	p.now = func() time.Time { return time.Unix(now, 0) }
	g.Now = p.now
	var report control.PathReport
	source := followSource(t, &s, &report)
	refresh := func(want string) {
		t.Helper()
		s.At, s.Until = now, now+authority.LeaseSec
		for i, b := range s.Bindings {
			s.Nodes[i].Until = s.Until
			rec, err := g.Read(ctx, b.Limit)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := g.Renew(ctx, authority.Lease{Ingress: g.Audience, Route: b.Limit.Route(), Group: rec.Group, Digest: rec.Digest, Until: s.Until}); err != nil {
				t.Fatal(err)
			}
		}
		s.Permit.Until = s.Until
		*s.Permit = s.Permit.Sign(key)
		if err := source.Refresh(ctx, p); err != nil || !p.Ready(ctx) {
			t.Fatalf("refresh at %d dropped approved fallback: %v", now, err)
		}
		if report.At != now || report.Serving != (want == "east.test") || len(report.Targets) != 2 || len(report.Routes) != 2 {
			t.Fatalf("incorrect coverage at %d: %+v", now, report)
		}
		sent = ""
		if w := infer(p, fmt.Sprintf("request-%d", now)); w.Code != 200 || sent != want {
			t.Fatal(now, w.Code, w.Body, sent)
		}
	}
	refresh("east.test")
	cold = true
	now = 102
	refresh("west.test")
	if w := infer(p, "exhausted"); w.Code != 429 {
		t.Fatal("rerouting bypassed surviving limit", w.Code)
	}
	cold = false
	for now = 104; now < 132; now += 2 {
		refresh("west.test")
	}
	refresh("east.test")
	now += authority.LeaseSec
	if p.Ready(ctx) || infer(p, "expired").Code != 503 {
		t.Fatal("expired lease still served")
	}
}

func TestFollowRequiresContinuousAuthorization(t *testing.T) {
	for _, fault := range []string{"initial", "disabled", "expired", "expired-target", "no-coverage", "policy", "generation", "profile", "target", "permit", "revoked", "unconfirmed", "all-cold", "breaker"} {
		t.Run(fault, func(t *testing.T) {
			ctx := t.Context()
			cold := false
			p, g, s, _ := leasedRegional(t, func(r *http.Request) (*http.Response, error) {
				if r.URL.Path != "/health" {
					t.Fatal("unexpected engine call")
				}
				resp := chatResponse("")
				resp.Header.Set("X-InferShift-Warm", "ready")
				if cold && (r.URL.Host == "east.test" || fault == "all-cold") {
					resp.StatusCode = 503
				}
				return resp, nil
			}, true)
			p.cfg.PlanID, p.cfg.Managed, p.cfg.ReadinessTimeoutMS = "follow", false, 100
			if fault == "disabled" {
				p.cfg.ReadinessTimeoutMS = 0
			}
			if fault == "expired-target" {
				s.Nodes[0].Until = 101
			}
			var report control.PathReport
			source := followSource(t, &s, &report)
			if fault != "initial" {
				if err := source.Refresh(ctx, p); err != nil {
					t.Fatal(err)
				}
			}
			cold = true
			switch fault {
			case "expired":
				p.now = func() time.Time { return time.Unix(s.Until, 0) }
			case "expired-target":
				p.now = func() time.Time { return time.Unix(101, 0) }
				s.At, s.Nodes[0].Until = 101, 109
			case "policy":
				s.Policy.Version++
			case "generation":
				s.Generation++
			case "profile":
				s.Bindings[0].Input++
			case "target":
				s.Nodes[1].GPUs++
			case "no-coverage":
				s.Nodes = s.Nodes[1:]
			case "permit":
				s.Permit.Until++
			case "revoked":
				if err := g.Handle(ctx, gateway.Event{Pool: "x", Class: "interactive", Plan: s.Plan, Action: "FREEZE", RequestID: "revoke"}); err != nil {
					t.Fatal(err)
				}
			case "unconfirmed":
				transport := source.Transport
				source.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
					if r.Method == "POST" {
						return nil, context.DeadlineExceeded
					}
					return transport.RoundTrip(r)
				})
			case "breaker":
				p.recordHealth(Path{Target: "east"}, false)
				cold = false
			}
			err := source.Refresh(ctx, p)
			switch fault {
			case "breaker":
				if err != nil || !p.Ready(ctx) || report.Serving || len(report.Unavailable) != 1 || report.Unavailable[0] != "local/x/interactive" {
					t.Fatal("breaker lost fallback", err, report)
				}
			case "all-cold":
				if err != nil || p.Ready(ctx) || report.Serving || len(report.Unavailable) != 2 || infer(p, "offline").Code != 503 {
					t.Fatal("empty region advertised health", err, report)
				}
			default:
				if err == nil || p.Ready(ctx) || p.state.Load() != nil {
					t.Fatal("unconfirmed snapshot remained available", err)
				}
			}
		})
	}
}

func TestChatColdTargetBeforeTokenization(t *testing.T) {
	for _, maxPools := range []int{0, 1, 2} {
		var calls []string
		p, _, _ := chatFixture(t, "vllm", func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/health" {
				resp := chatResponse("")
				resp.Header.Set("X-InferShift-Warm", "ready")
				if r.URL.Host == "east.test" {
					resp.StatusCode = 503
				}
				return resp, nil
			}
			calls = append(calls, r.URL.Host+r.URL.Path)
			if r.URL.Path == "/tokenize" {
				return chatTokens(), nil
			}
			return chatResponse(resultChat), nil
		})
		c := p.cfg.Clients[subjectURI]
		c.MaxPools = maxPools
		p.cfg.Clients[subjectURI] = c
		p.cfg.ReadinessTimeoutMS = 100
		w := chatSubmit(p, simpleChat)
		if maxPools < 2 {
			if w.Code != 503 || len(calls) != 0 {
				t.Fatal("unauthorized fallback", maxPools, w.Code, calls)
			}
		} else if w.Code != 200 || len(calls) != 2 || calls[0] != "west.test/tokenize" || calls[1] != "west.test"+chatURL {
			t.Fatal("tokenizer and dispatch must use healthy target", w.Code, calls)
		}
	}
}
