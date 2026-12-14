package routing

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/testutil"
)

func leasedRegional(t testing.TB, rt roundTrip, atomic bool) (*Plane, *gateway.Gateway, Snapshot, ed25519.PrivateKey) {
	t.Helper()
	p, g, s := regionalFixture(t, rt, false)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	g.DB = &testutil.Memory{}
	g.Keys["signer"] = pub
	g.RequireLease = true
	p.cfg.Managed = true
	s.Trust = g.Trust
	c := p.cfg.Clients[subjectURI]
	c.TokenizerDigest = model.Hash("tokenizer")
	p.cfg.Clients[subjectURI] = c
	for i := range s.Nodes {
		s.Nodes[i].TokenizerDigest = c.TokenizerDigest
	}
	permit := authority.Permit{Group: model.Hash("group"), Plan: s.Plan, Resources: model.Hash("quota"), Atomic: model.Hash("shards"), Trust: g.Trust, Until: s.Until}.Sign(key)
	if atomic {
		s.Permit = &permit
	}
	for _, b := range s.Bindings {
		l := b.Limit
		route := g.Routes[l.Route()]
		route.RequireProof = true
		g.Routes[l.Route()] = route
		payload := authority.Payload{
			LeaseUntil: 108, RequireProof: true, ID: model.NewID(), Scope: route.Scope,
			Issuer: g.Issuer, Audience: g.Audience, Trust: g.Trust, Epoch: 1, Seq: 1,
			Plan: s.Plan, Resources: permit.Resources, Commit: model.Hash("commit"), Config: route.Config,
			From: "1970-01-01T00:01:35Z", Until: "1970-01-01T00:02:20Z", Limits: []model.Limit{l}, KeyID: "signer",
		}
		if atomic {
			payload.Atomic = permit.Atomic
		}
		grant := payload.Sign(key)
		if _, err := g.Install(t.Context(), grant); err != nil {
			t.Fatal(err)
		}
		if _, err := g.Renew(t.Context(), authority.Lease{Ingress: g.Audience, Route: l.Route(), Group: permit.Group, Digest: model.Hash(grant), Until: 108}); err != nil {
			t.Fatal(err)
		}
	}
	return p, g, s, key
}

func TestAtomicTokenizationAndAdmission(t *testing.T) {
	calls := 0
	p, g, s, _ := leasedRegional(t, func(r *http.Request) (*http.Response, error) {
		calls++
		body, err := io.ReadAll(r.Body)
		if err != nil || bytes.Contains(body, []byte("Permit")) || r.Header.Get("X-InferShift-Permit") != "" {
			t.Fatal("credential leaked to engine", err)
		}
		if r.URL.Path == "/tokenize" {
			res := response(`{"count":2,"tokens":[1,2]}`)
			res.Header.Set("X-Tokenizer-Digest", model.Hash("tokenizer"))
			return res, nil
		}
		return response(`{"model":"chat","choices":[{"text":"ok","finish_reason":"stop"}]}`), nil
	}, true)
	ctx := t.Context()
	pending := s
	pending.Permit = nil
	if err := p.Apply(ctx, pending); err != nil {
		t.Fatal(err)
	}
	header := http.Header{"X-InferShift-Permit": {string(model.Canonical(s.Permit))}}
	const endpoint = "/v1/text/completions"
	if w := regionalPost(p, endpoint, "not-ready", textCompletion, nil); w.Code != 503 || calls != 0 {
		t.Fatal(w.Code, calls)
	}
	if w := regionalPost(p, endpoint, "header", textCompletion, header); w.Code != 400 || calls != 0 {
		t.Fatal(w.Code, calls)
	}
	injected := strings.TrimSuffix(textCompletion, "}") + `,"Permit":` + string(model.Canonical(s.Permit)) + "}"
	if w := regionalPost(p, endpoint, "injected", injected, nil); w.Code != 400 || calls != 0 {
		t.Fatal(w.Code, calls)
	}
	bad := *s.Permit
	bad.Until++
	pending.Permit = &bad
	if err := p.Apply(ctx, pending); err == nil {
		t.Fatal("tampered permit applied")
	}
	if err := p.Apply(ctx, s); err != nil {
		t.Fatal(err)
	}
	s.Permit.Signature = ""
	if w := regionalPost(p, endpoint, "active", textCompletion, nil); w.Code != 200 || calls != 2 {
		t.Fatal(w.Code, w.Body.String(), calls)
	}
	if r, err := g.Read(ctx, s.Bindings[0].Limit); err != nil || r.Accepted != 1 || r.Active != 0 || r.Completed != 1 {
		t.Fatal(r, err)
	}
	pending.Permit = nil
	if err := p.Apply(ctx, pending); err == nil {
		t.Fatal("permit downgrade accepted")
	}
	p.now = func() time.Time { return time.Unix(s.Until, 0) }
	if w := regionalPost(p, endpoint, "expired", textCompletion, nil); w.Code != 503 || calls != 2 || p.Ready(ctx) {
		t.Fatal(w.Code, calls)
	}
}

func TestAtomicRefreshReplacesCredentialAndClearsOnFailure(t *testing.T) {
	p, g, s, key := leasedRegional(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/health" {
			return response("{}"), nil
		}
		return response(`{"choices":[{"text":"ok","finish_reason":"stop"}]}`), nil
	}, true)
	ctx := t.Context()
	current := int64(100)
	p.now = func() time.Time { return time.Unix(current, 0) }
	g.Now = p.now
	var raw []byte
	r := Remote{ClockErrorMS: 10, Control: "https://control.test", Token: func() (string, error) { return "token", nil }, Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		if req.Method == "GET" {
			return response(string(raw)), nil
		}
		b, err := io.ReadAll(req.Body)
		if err != nil || bytes.Contains(b, []byte("Permit")) {
			t.Fatal("credential in path report", err)
		}
		return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
	})}
	raw = model.Canonical(s)
	if err := r.Refresh(ctx, p); err != nil || !p.Ready(ctx) || p.state.Load().Until != s.Permit.Until-1 {
		t.Fatal("initial refresh", err)
	}
	current = 104
	s.At, s.Until = 104, 108
	s.Permit.Until = s.Until
	*s.Permit = s.Permit.Sign(key)
	raw = model.Canonical(s)
	if err := r.Refresh(ctx, p); err != nil || !p.Ready(ctx) {
		t.Fatal("refresh", err)
	}
	current = 106
	if w := infer(p, "renewal"); w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	raw = bytes.Replace(raw, []byte(`"Permit":`), []byte(`"Permit":{},"Permit":`), 1)
	if err := r.Refresh(ctx, p); err == nil || p.Ready(ctx) || p.state.Load() != nil {
		t.Fatal("malformed refresh retained old state")
	}
	s.Permit = nil
	raw = model.Canonical(s)
	if err := r.Refresh(ctx, p); err == nil || p.Ready(ctx) {
		t.Fatal("missing permit accepted")
	}
}
