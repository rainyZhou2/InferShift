package gateway

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/testutil"
)

func atomicFixture(t *testing.T) (*Gateway, authority.Grant, authority.Permit, ed25519.PrivateKey) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	l := model.Limit{Pool: "pool", Ingress: "gw", Class: "chat", RPS: 2, Retry: 1, InFlight: 2, Bottleneck: "LINK"}
	g := &Gateway{Enabled: true, RequireLease: true, Trust: 1, DB: &testutil.Memory{}, Issuer: "controller", Audience: l.Ingress, Now: func() time.Time { return time.Unix(100, 0) }, Skew: 250 * time.Millisecond,
		Keys: map[string]ed25519.PublicKey{"key": pub}, Routes: map[string]Route{l.Route(): {RequireProof: true, Scope: "chat", Config: "base", MaxRPS: 2, MaxInFlight: 2}}}
	grant := authority.Payload{Atomic: model.Hash("manifest"), RequireProof: true, LeaseUntil: 105, ID: "id", Scope: "chat", Issuer: g.Issuer, Audience: g.Audience, Trust: g.Trust, Epoch: 1, Seq: 1, Plan: model.Hash("plan"), Resources: model.Hash("resources"), Commit: model.Hash("commit"), Config: "base", From: "1970-01-01T00:01:35Z", Until: "1970-01-01T00:02:20Z", Limits: []model.Limit{l}, KeyID: "key"}.Sign(key)
	if r, err := g.Install(t.Context(), grant); err != nil || !r.Matches(grant) {
		t.Fatal(r, err)
	}
	permit := authority.Permit{Group: model.Hash("group"), Plan: grant.Plan, Resources: grant.Resources, Atomic: grant.Atomic, Trust: grant.Trust, Until: 104}.Sign(key)
	return g, grant, permit, key
}

func TestAtomicLeaseCannotAdmitWithoutConfirmedPermit(t *testing.T) {
	g, grant, signed, key := atomicFixture(t)
	ctx := t.Context()
	l := grant.Limits[0]
	event := Event{Pool: l.Pool, Class: l.Class, Plan: grant.Plan, RequestID: "first", Action: "START", Permit: &signed}
	probe := Probe{Plan: grant.Plan, Scope: grant.Scope, Trust: grant.Trust, Bindings: []Binding{{Config: grant.Config, Limit: l}}}
	if err := g.Check(ctx, probe); err != nil {
		t.Fatal("dry preflight", err)
	}
	probe.Serving = true
	reject := func(v *authority.Permit) {
		t.Helper()
		probe.Permit, event.Permit = v, v
		if g.Check(ctx, probe) == nil {
			t.Fatal("unconfirmed serving probe")
		}
		for _, action := range []string{"START", "RETRY"} {
			event.Action = action
			if g.Handle(ctx, event) == nil {
				t.Fatal("admitted", action)
			}
		}
	}
	reject(&signed)
	lease := authority.Lease{Ingress: g.Audience, Route: l.Route(), Digest: model.Hash(grant), Group: signed.Group, Until: 106}
	for range 2 {
		if r, err := g.Renew(ctx, lease); err != nil || r.Group != signed.Group || r.LeaseUntil != lease.Until || r.Frozen {
			t.Fatal(r, err)
		}
	}
	reject(nil)
	for _, change := range []func(*authority.Permit){
		func(p *authority.Permit) { p.Group = model.Hash("other") },
		func(p *authority.Permit) { p.Plan = model.Hash("other") },
		func(p *authority.Permit) { p.Atomic = model.Hash("other") },
		func(p *authority.Permit) { p.Resources = model.Hash("other") },
		func(p *authority.Permit) { p.Trust++ },
		func(p *authority.Permit) { p.Until = 107 },
		func(p *authority.Permit) { p.Until = 100 },
	} {
		v := signed
		change(&v)
		v = v.Sign(key)
		reject(&v)
	}
	tampered := signed
	tampered.Until++
	reject(&tampered)
	_, other, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wrong := signed.Sign(other)
	reject(&wrong)
	if r, err := g.Read(ctx, l); err != nil || r.Accepted != 0 || r.Active != 0 || r.Frozen {
		t.Fatal(r, err)
	}
	probe.Permit, event.Permit = &signed, &signed
	if err := g.Check(ctx, probe); err != nil {
		t.Fatal(err)
	}
	event.Action = "START"
	if err := g.Handle(ctx, event); err != nil {
		t.Fatal(err)
	}
	event.RequestID = "second"
	if g.Handle(ctx, event) == nil {
		t.Fatal("permit bypassed rate")
	}
	event.Action = "RETRY"
	if err := g.Handle(ctx, event); err != nil {
		t.Fatal(err)
	}
	g.Now = func() time.Time { return time.Unix(103, 750000000) }
	for _, id := range []string{"first", "second"} {
		event.Action, event.RequestID, event.Permit = "FINISH", id, nil
		if err := g.Handle(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	event.RequestID = "expired"
	reject(&signed)
	if r, err := g.Read(ctx, l); err != nil || r.Accepted != 2 || r.Active != 0 || r.Completed != 2 || r.Frozen {
		t.Fatal(r, err)
	}
	next := signed
	next.Until = 106
	next = next.Sign(key)
	event.Action, event.Permit = "START", &next
	if err := g.Handle(ctx, event); err != nil {
		t.Fatal(err)
	}
}

func TestStrictAtomicEventWire(t *testing.T) {
	g, grant, permit, _ := atomicFixture(t)
	l := grant.Limits[0]
	if _, err := g.Renew(t.Context(), authority.Lease{Ingress: g.Audience, Route: l.Route(), Digest: model.Hash(grant), Group: permit.Group, Until: 106}); err != nil {
		t.Fatal(err)
	}
	e := Event{Pool: l.Pool, Class: l.Class, Plan: grant.Plan, RequestID: "wire", Action: "START", Permit: &permit}
	raw := model.Canonical(e)
	ingress, _ := url.Parse("spiffe://router")
	handler := g.Handler("spiffe://controller", ingress.String())
	call := func(data []byte) int {
		r := httptest.NewRequest("POST", "/internal/events", bytes.NewReader(data))
		r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{ingress}}}}}
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w.Code
	}
	for _, bad := range []string{`"extra":1,"Until":`, `"Until":104,"Until":`, `"until":`, `"Until":null,"X":`} {
		if code := call(bytes.Replace(raw, []byte(`"Until":`), []byte(bad), 1)); code != 400 {
			t.Fatal("invalid permit wire", code)
		}
	}
	if code := call(raw); code != 204 {
		t.Fatal("valid event", code)
	}
}

func TestAtomicProbeChecksEveryBindingAndSigner(t *testing.T) {
	for _, drift := range []string{"none", "lease", "group", "key"} {
		t.Run(drift, func(t *testing.T) {
			g, grant, permit, key := atomicFixture(t)
			ctx := t.Context()
			l := grant.Limits[0]
			q := Probe{Plan: grant.Plan, Scope: grant.Scope, Trust: grant.Trust, Serving: true, Permit: &permit}
			prepare := func(a authority.Grant, group string) {
				t.Helper()
				limit := a.Limits[0]
				if _, err := g.Renew(ctx, authority.Lease{Ingress: g.Audience, Route: limit.Route(), Digest: model.Hash(a), Group: group, Until: a.LeaseUntil}); err != nil {
					t.Fatal(err)
				}
				q.Bindings = append(q.Bindings, Binding{Config: a.Config, Limit: limit})
			}
			prepare(grant, permit.Group)
			second := grant.Payload
			other := l
			other.Pool = "other"
			second.Limits = []model.Limit{other}
			second.ID = "other"
			g.Routes[other.Route()] = g.Routes[l.Route()]
			group := permit.Group
			switch drift {
			case "lease":
				second.LeaseUntil = permit.Until - 1
			case "group":
				group = model.Hash("other")
			case "key":
				pub, priv, err := ed25519.GenerateKey(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				key = priv
				second.KeyID = "rotated"
				g.Keys[second.KeyID] = pub
			}
			signed := second.Sign(key)
			if _, err := g.Install(ctx, signed); err != nil {
				t.Fatal(err)
			}
			prepare(signed, group)
			if err := g.Check(ctx, q); (err == nil) != (drift == "none") {
				t.Fatal("incorrect probe outcome", err)
			}
		})
	}
}
