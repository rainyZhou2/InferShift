package routing

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func regionalFixture(t testing.TB, rt roundTrip, split bool) (*Plane, *gateway.Gateway, Snapshot) {
	t.Helper()
	p, _, nodes := sampleSchedule()
	p.Strategy = "topology"
	now := func() time.Time { return time.Unix(100, 0) }
	key, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	g := &gateway.Gateway{Enabled: true, DB: &testutil.Memory{}, Now: now, Trust: 1, Issuer: "issuer", Audience: "local", Keys: map[string]ed25519.PublicKey{"signer": key}, Routes: map[string]gateway.Route{}}
	snap := Snapshot{Domain: "t/chat/", PlanID: "plan", Plan: model.Hash("bound"), At: 99, Until: 106, Generation: 4, Policy: p, Bindings: []Binding{}}
	cfg := Regional{Domain: snap.Domain, PlanID: "plan", Ingress: "local", OperatorURI: "spiffe://service/operator", Slots: 4, Queue: 8, Backends: map[string]Backend{}, Clients: map[string]Client{"spiffe://service/tenant": {Class: "interactive", Origin: "east", Version: "v1", Mode: "auto", Model: "chat"}}}
	if split {
		nodes[0].Stage = "prefill"
		d := nodes[0]
		d.Stage, d.ID = "decode", "decoder"
		nodes = []Node{nodes[0], d}
	}
	for _, n := range nodes {
		cfg.Backends[n.ID] = Backend{URL: "https://" + n.ID + ".test", Cluster: n.Cluster, Model: n.Model, Stage: n.Stage, Version: n.Version, Revision: n.Revision, Config: "base", Pool: n.Pool, Engine: n.Engine}
		if n.Stage == "decode" {
			continue
		}
		l := model.Limit{Pool: n.Pool, Ingress: "local", Class: "interactive", RPS: 1, InFlight: 1, Bottleneck: "LINK"}
		g.Routes[l.Route()] = gateway.Route{Scope: "chat", Config: "base", MaxRPS: 1, MaxInFlight: 1}
		grant := authority.Payload{ID: "grant", Issuer: "issuer", Audience: "local", Trust: 1, Scope: "chat", Epoch: 1, Seq: 1, Plan: snap.Plan, Commit: model.Hash("committed"), Resources: model.Hash("quota"), Config: "base", From: time.Unix(95, 0).UTC().Format(time.RFC3339), Until: time.Unix(140, 0).UTC().Format(time.RFC3339), Limits: []model.Limit{l}, KeyID: "signer"}.Sign(private)
		if _, err := g.Install(t.Context(), grant); err != nil {
			t.Fatal(err)
		}
		snap.Bindings = append(snap.Bindings, Binding{l, n.Model, n.Zone, "base", 64, 32, 2})
	}
	snap.Nodes = nodes
	plane, err := NewPlane(cfg, &testutil.Memory{}, g, rt, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := plane.Apply(t.Context(), snap); err != nil {
		t.Fatal(err)
	}
	return plane, g, snap
}

func infer(p *Plane, id string) *httptest.ResponseRecorder {
	return submitInference(p, id, false)
}
func submitInference(p *Plane, id string, streaming bool) *httptest.ResponseRecorder {
	v := Completion{Model: "chat", Prompt: []int64{1, 2, 3}, MaxTokens: 10, Stream: streaming}
	r := httptest.NewRequest("POST", "/v1/completions", bytes.NewReader(model.Canonical(v)))
	r.Header.Set("Idempotency-Key", id)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer secret")
	uri, _ := url.Parse("spiffe://service/tenant")
	r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{uri}}}}}
	w := httptest.NewRecorder()
	p.ServeHTTP(w, r)
	return w
}
func response(raw string) *http.Response {
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(raw))}
}
func TestGrantAndNoReplay(t *testing.T) {
	calls := atomic.Int64{}
	p, g, s := regionalFixture(t, func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		if r.Header.Get(planHeader) != model.Hash("bound") || r.Header.Get("X-InferShift-Route") != "local/x/interactive" || r.Header.Get("X-Request-ID") != "first" {
			t.Error("missing admitted request binding")
		}
		if r.Header.Get("Authorization") != "" {
			t.Error("caller token leaked")
		}
		return nil, context.DeadlineExceeded
	}, false)
	w := infer(p, "first")
	if w.Code != 502 || calls.Load() != 1 {
		t.Fatalf("replayed or missed timeout %d %s", w.Code, w.Body.String())
	}
	rec, err := g.Read(t.Context(), s.Bindings[0].Limit)
	if err != nil || rec.Active != 1 {
		t.Fatal("timeout returned in-flight allowance", rec, err)
	}
	if w := infer(p, "first"); w.Code != 202 || !strings.Contains(w.Body.String(), "HOLD") || calls.Load() != 1 {
		t.Fatal(w.Body.String())
	}
	evidence, err := store.Get[record](t.Context(), p.db, "request/t/chat/first")
	if err != nil || evidence.Trace.State != "HOLD" || evidence.Trace.TerminalMS != 100000 {
		t.Fatal(err, evidence)
	}
}
func TestNoForwardingWithoutAvailableGrant(t *testing.T) {
	count := 0
	p, g, s := regionalFixture(t, func(r *http.Request) (*http.Response, error) {
		count++
		if r.URL.Host != "west.test" || r.URL.Path != "/v1/completions" {
			t.Fatal("misrouted", r.URL)
		}
		return response(`{"choices":[{"text":"ok","finish_reason":"stop"}]}`), nil
	}, false)
	err := g.Handle(t.Context(), gateway.Event{Pool: "x", Class: "interactive", Plan: s.Plan, RequestID: "other", Action: "START"})
	if err != nil {
		t.Fatal(err)
	}
	if w := infer(p, "next"); w.Code != 200 || count != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := infer(p, "deny"); w.Code != 429 || count != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := infer(p, "next"); w.Code != 202 || count != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	s.Until = 100
	if p.Apply(t.Context(), s) == nil {
		t.Fatal("accepted expired config")
	}
}
func TestPDTransferAndRelease(t *testing.T) {
	count := 0
	p, g, s := regionalFixture(t, func(r *http.Request) (*http.Response, error) {
		count++
		if r.URL.Path == "/internal/prefill" {
			return response(`{"RequestID":"pd","Handle":"sealed","Decode":"decoder","Until":105}`), nil
		}
		if r.URL.Host != "decoder.test" || r.Header.Get("X-KV-Handle") != "sealed" {
			t.Fatal(r.URL, r.Header)
		}
		resp := response(`{"choices":[{"text":"ok","finish_reason":"length"}]}`)
		resp.Header.Set("X-KV-Released", "pd")
		return resp, nil
	}, true)
	if w := infer(p, "pd"); w.Code != 200 || count != 2 {
		t.Fatal(w.Code, w.Body.String())
	}
	rec, err := g.Read(t.Context(), s.Bindings[0].Limit)
	if err != nil || rec.Active != 0 {
		t.Fatal(rec, err)
	}
}
func TestConcurrentClaimsAcrossReplicas(t *testing.T) {
	count := atomic.Int64{}
	rt := roundTrip(func(r *http.Request) (*http.Response, error) {
		count.Add(1)
		return response(`{"choices":[{"text":"ok","finish_reason":"stop"}]}`), nil
	})
	p, g, s := regionalFixture(t, rt, false)
	other, err := NewPlane(p.cfg, p.db, g, rt, p.now)
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Apply(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	status := make(chan int, 2)
	for _, replica := range []*Plane{p, other} {
		go func() { status <- infer(replica, "once").Code }()
	}
	a, b := <-status, <-status
	if min(a, b) != 200 || max(a, b) != 202 || count.Load() != 1 {
		t.Fatal(a, b, count.Load())
	}
}
func TestCircuitBreakerAndExpiredSignal(t *testing.T) {
	p, _, s := regionalFixture(t, func(*http.Request) (*http.Response, error) { return nil, context.Canceled }, false)
	client := p.cfg.Clients["spiffe://service/tenant"]
	_, q, _ := sampleSchedule()
	q.Input = 10
	q.Output = 10
	for range 3 {
		p.recordHealth(Path{Target: "east"}, false)
	}
	nodes, _ := p.candidates(&s, client, q, 100)
	if len(nodes) != 1 || nodes[0].ID != "west" {
		t.Fatal(nodes)
	}
	if decision := p.scheduler.Schedule(s.Policy, q, nodes, 110); decision.Verdict != "UNKNOWN" {
		t.Fatal(decision)
	}
}

type gateFunc func(context.Context, gateway.Event) error

func (f gateFunc) Handle(ctx context.Context, e gateway.Event) error { return f(ctx, e) }

func TestReplayWithoutFreshSnapshot(t *testing.T) {
	count := 0
	p, _, _ := regionalFixture(t, func(*http.Request) (*http.Response, error) { count++; return nil, context.DeadlineExceeded }, false)
	if w := infer(p, "replay"); w.Code != 502 {
		t.Fatal(w.Code)
	}
	p.state.Store(nil)
	if w := infer(p, "replay"); w.Code != 202 || !strings.Contains(w.Body.String(), "HOLD") {
		t.Error(w.Code, w.Body.String())
	}
	if w := submitInference(p, "replay", true); w.Code != 409 || count != 1 {
		t.Error(w.Code, count)
	}
}
func TestStreamBeforeAndAfterCommit(t *testing.T) {
	for _, data := range []string{"", "data: [DONE]\n\n", "data: {}\n\n", "data: nope\n\n", "data: " + `{"choices":[{"text":"ok","finish_reason":"stop"}]}` + "\n\ndata: " + `{"choices":[{"text":"late","finish_reason":null}]}` + "\n\ndata: [DONE]\n\n"} {
		p, g, s := regionalFixture(t, func(*http.Request) (*http.Response, error) {
			r := response(data)
			r.Header.Set("Content-Type", "text/event-stream")
			return r, nil
		}, false)
		w := submitInference(p, "stream", true)
		if !strings.Contains(data, "late") && w.Code != 502 || strings.Contains(w.Body.String(), "late") || strings.Contains(w.Body.String(), "[DONE]") {
			t.Errorf("%q: %d %s", data, w.Code, w.Body.String())
		}
		rec, err := g.Read(t.Context(), s.Bindings[0].Limit)
		if err != nil || rec.Active != 1 {
			t.Error("released malformed stream", rec, err)
		}
	}
}
func TestRevalidateBeforeFallbackAndDispatch(t *testing.T) {
	for _, kind := range []string{"fallback", "snapshot", "fence", "target"} {
		t.Run(kind, func(t *testing.T) {
			sent, starts := 0, 0
			p, g, s := regionalFixture(t, func(*http.Request) (*http.Response, error) { sent++; return nil, context.DeadlineExceeded }, false)
			p.gate = gateFunc(func(ctx context.Context, e gateway.Event) error {
				if e.Action != "START" {
					return g.Handle(ctx, e)
				}
				starts++
				if kind == "fallback" {
					p.state.Store(nil)
					return model.Fail(429, "rate-limit")
				}
				if err := g.Handle(ctx, e); err != nil {
					return err
				}
				switch kind {
				case "snapshot":
					p.state.Store(nil)
				case "fence":
					return store.Update(ctx, p.db, func(tx *store.Tx) error {
						m := s.mark()
						m.Generation++
						tx.Put("fence/"+s.Domain+s.PlanID, m)
						return nil
					})
				case "target":
					p.now = func() time.Time { return time.Unix(103, 0) }
				}
				return nil
			})
			s.Nodes[0].Until = 102
			if err := p.Apply(t.Context(), s); err != nil {
				t.Fatal(err)
			}
			w := infer(p, "fence")
			if w.Code < 400 || sent != 0 || starts != 1 {
				t.Fatal(w.Code, sent, starts)
			}
		})
	}
}
func TestDecodeBoundRejectsBeforeReadingBody(t *testing.T) {
	p, _, _ := regionalFixture(t, func(*http.Request) (*http.Response, error) { return nil, context.Canceled }, false)
	for range cap(p.decoding) {
		p.decoding <- struct{}{}
	}
	w := infer(p, "busy")
	if w.Code != 429 || !strings.Contains(w.Body.String(), "decode-busy") {
		t.Fatal(w.Code, w.Body.String())
	}
}
func TestRevokedBetweenPrefillAndDecode(t *testing.T) {
	var current *Plane
	calls := 0
	p, g, s := regionalFixture(t, func(r *http.Request) (*http.Response, error) {
		calls++
		current.state.Store(nil)
		return response(`{"RequestID":"pd","Handle":"sealed","Decode":"decoder","Until":105}`), nil
	}, true)
	current = p
	if w := infer(p, "pd"); w.Code != 502 || calls != 1 {
		t.Fatal(w.Code, calls)
	}
	receipt, err := g.Read(t.Context(), s.Bindings[0].Limit)
	if err != nil || receipt.Active != 1 {
		t.Fatal("unknown transfer released", receipt, err)
	}
}
func TestInactiveTargetBeforeFallback(t *testing.T) {
	starts := 0
	p, _, s := regionalFixture(t, func(*http.Request) (*http.Response, error) { t.Fatal("stale call"); return nil, context.Canceled }, false)
	s.Nodes[1].Until = 101
	if err := p.Apply(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	p.gate = gateFunc(func(context.Context, gateway.Event) error {
		starts++
		p.now = func() time.Time { return time.Unix(101, 0) }
		return model.Fail(429, "rate-limit")
	})
	if w := infer(p, "request"); w.Code < 400 || starts != 1 {
		t.Fatal(w.Code, starts)
	}
}
