package routing

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"infershift/internal/gateway"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"infershift/internal/model"
)

const subjectURI = "spiffe://service/tenant"

func regionalPost(p *Plane, endpoint, id, body string, headers http.Header) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", endpoint, strings.NewReader(body))
	uri, _ := url.Parse(subjectURI)
	r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{uri}}}}}
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", id)
	r.Header.Set("Authorization", "Bearer token")
	for k, v := range headers {
		for _, value := range v {
			r.Header.Add(k, value)
		}
	}
	w := httptest.NewRecorder()
	p.ServeHTTP(w, r)
	return w
}

const tokenRequest = `{"model":"chat","prompt":[1],"max_tokens":2,"stream":false}`
const textCompletion = `{"model":"chat","prompt":"input","max_tokens":2,"stream":false}`

func TestBoundPlanBeforeDispatch(t *testing.T) {
	var calls int
	p, _, s := regionalFixture(t, func(r *http.Request) (*http.Response, error) {
		calls++
		return response(`{"choices":[{"text":"ok","finish_reason":"stop"}]}`), nil
	}, false)
	c := p.cfg.Clients[subjectURI]
	c.TokenizerDigest = model.Hash("tokenizer")
	p.cfg.Clients[subjectURI] = c
	for i := range s.Nodes {
		s.Nodes[i].TokenizerDigest = c.TokenizerDigest
	}
	if err := p.Apply(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	for endpoint, body := range map[string]string{"/v1/completions": tokenRequest, "/v1/text/completions": textCompletion} {
		for _, tc := range []struct {
			values []string
			status int
		}{{[]string{model.Hash("other")}, 412}, {[]string{s.Plan, s.Plan}, 400}, {[]string{""}, 400}, {[]string{"bad"}, 400}} {
			w := regionalPost(p, endpoint, "bound", body, http.Header{"X-InferShift-Plan": tc.values})
			if w.Code != tc.status || calls != 0 {
				t.Fatalf("%s %d %d", endpoint, w.Code, calls)
			}
		}
	}
	w := regionalPost(p, "/v1/completions", "bound", tokenRequest, http.Header{"X-InferShift-Plan": {s.Plan}})
	if w.Code != 200 || calls != 1 {
		t.Fatalf("%d %d", w.Code, calls)
	}
}

func TestChangedPlanAfterTokenization(t *testing.T) {
	var p *Plane
	var s Snapshot
	var calls int
	digest := model.Hash("tokenizer")
	p, _, s = regionalFixture(t, func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Path != "/tokenize" {
			t.Fatal("generation under different plan")
		}
		_, _ = io.Copy(io.Discard, r.Body)
		s.PlanID = "new"
		s.Plan = model.Hash("different plan")
		if err := p.Apply(t.Context(), s); err != nil {
			t.Fatal(err)
		}
		out := response(`{"count":1,"tokens":[1]}`)
		out.Header.Set("X-Tokenizer-Digest", digest)
		return out, nil
	}, false)
	p.cfg.PlanID = "follow"
	g := p.gate.(*gateway.Gateway)
	for k, v := range g.Routes {
		v.RequireProof = true
		g.Routes[k] = v
	}
	s.Trust = g.Trust
	c := p.cfg.Clients[subjectURI]
	c.TokenizerDigest = digest
	p.cfg.Clients[subjectURI] = c
	for i := range s.Nodes {
		s.Nodes[i].TokenizerDigest = digest
	}
	if err := p.Apply(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	w := regionalPost(p, "/v1/text/completions", "changed", textCompletion, http.Header{"X-InferShift-Plan": {s.Plan}})
	if w.Code != 412 || calls != 1 {
		t.Fatal(w.Code, calls)
	}
	if rows, err := p.history(t.Context()); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
}

func TestLimitExplicitAdmissionFallback(t *testing.T) {
	for _, tc := range []struct {
		maxPools int
		expected int
	}{{1, 429}, {2, 200}} {
		var calls int
		p, g, s := regionalFixture(t, func(r *http.Request) (*http.Response, error) {
			calls++
			if r.URL.Host != "west.test" {
				t.Fatal("expected fallback")
			}
			return response(`{"choices":[{"text":"ok","finish_reason":"stop"}]}`), nil
		}, false)
		var c Client
		if err := json.Unmarshal([]byte(fmt.Sprintf(`{"MaxPools":%d}`, tc.maxPools)), &c); err != nil {
			t.Fatal(err)
		}
		c.Class, c.Model, c.Version, c.Origin, c.Mode = "interactive", "chat", "v1", "east", "auto"
		p.cfg.Clients[subjectURI] = c
		if err := g.Handle(t.Context(), gateway.Event{Pool: "x", Class: c.Class, Plan: s.Plan, RequestID: "other", Action: "START"}); err != nil {
			t.Fatal(err)
		}
		w := infer(p, "admit")
		if w.Code != tc.expected || calls != tc.maxPools-1 {
			t.Fatal(w.Code, calls)
		}
		rows, err := p.history(t.Context())
		if err != nil || len(rows) != 1 || tc.maxPools == 2 && !strings.Contains(string(model.Canonical(rows)), `"DeclinedPools":"x"`) {
			t.Fatal(rows, err)
		}
	}
}
func TestSessionAffinityAcrossRequestKeys(t *testing.T) {
	chosen := map[string]bool{}
	for i := range 20 {
		session := fmt.Sprintf("opaque-private-%d", i)
		var first string
		for _, key := range []string{"turn-a", "turn-b"} {
			p, _, _ := regionalFixture(t, func(r *http.Request) (*http.Response, error) {
				if r.Header.Get("X-InferShift-Session") != "" {
					t.Fatal("session disclosed")
				}
				chosen[r.URL.Host] = true
				if first != "" && first != r.URL.Host {
					t.Fatal("different route for same session")
				}
				first = r.URL.Host
				return response(`{"choices":[{"text":"ok","finish_reason":"stop"}]}`), nil
			}, false)
			c := p.cfg.Clients[subjectURI]
			if err := json.Unmarshal([]byte(`{"Affinity":true}`), &c); err != nil {
				t.Fatal(err)
			}
			p.cfg.Clients[subjectURI] = c
			run := func(v string) *httptest.ResponseRecorder {
				return regionalPost(p, "/v1/completions", key, tokenRequest, http.Header{"X-InferShift-Session": {v}})
			}
			if w := run(session); w.Code != 200 {
				t.Fatal(w.Code)
			}
			if w := run(session); w.Code != 202 || strings.Contains(w.Body.String(), session) {
				t.Fatal(w.Code, w.Body)
			}
			if w := run("another"); w.Code != 409 {
				t.Fatal("session intent changed", w.Code)
			}
		}
	}
	if len(chosen) != 2 {
		t.Fatal("sessions collapsed to default target")
	}
}
func TestUnauthorizedOrMalformedSession(t *testing.T) {
	p, _, _ := regionalFixture(t, func(*http.Request) (*http.Response, error) { t.Fatal("unauthorized session"); return nil, nil }, false)
	for _, values := range [][]string{{"not-authorized"}, {"a", "a"}, {""}, {"bad session"}} {
		w := regionalPost(p, "/v1/completions", "session", tokenRequest, http.Header{"X-InferShift-Session": values})
		if w.Code != 400 {
			t.Fatal(w.Code)
		}
	}
}
