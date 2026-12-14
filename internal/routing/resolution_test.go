package routing

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"infershift/internal/authority"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/store"
	"net/http"
	"testing"
	"time"
)

func TestResolveRequiresIndependentDrain(t *testing.T) {
	ctx := t.Context()
	p, g, s := regionalFixture(t, func(*http.Request) (*http.Response, error) { return nil, context.DeadlineExceeded }, false)
	if infer(p, "lost").Code != 502 {
		t.Fatal("unexpected response")
	}
	row, err := store.Get[record](ctx, p.db, "request/t/chat/lost")
	if err != nil {
		t.Fatal(err)
	}
	q := Review{RequestID: "lost", TraceDigest: model.Hash(row.Trace), Engine: model.Hash("terminal"), KV: model.Hash("freed"), Outcome: "TERMINATED"}
	if _, err := p.resolve(ctx, q); err == nil {
		t.Fatal("released before drain")
	}
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	g.Keys["signer"] = pub
	l := s.Bindings[0].Limit
	l.RPS, l.InFlight = 0, 0
	grant := authority.Payload{ID: "stop", Issuer: g.Issuer, Audience: g.Audience, Trust: 1, Scope: "chat", Epoch: 1, Seq: 2, Plan: s.Plan, Commit: model.Hash("stop"), Resources: model.Hash("quota"), Config: "base", From: "1970-01-01T00:01:35Z", Until: "1970-01-01T00:02:20Z", Limits: []model.Limit{l}, KeyID: "signer"}.Sign(priv)
	if _, err := g.Install(ctx, grant); err != nil {
		t.Fatal(err)
	}
	g.Now = func() time.Time { return time.Unix(104, 0) }
	p.now = g.Now
	proof := gateway.DrainProof{Route: l.Route(), Plan: s.Plan, GrantID: grant.ID, SourceDigest: model.Hash("engine"), Watermark: 103, Terminal: []string{"lost"}}
	if err := g.Reconcile(ctx, proof); err != nil {
		t.Fatal(err)
	}
	wrong := q
	wrong.ReleaseDigest = model.Hash("another-grant")
	if _, err := p.resolve(ctx, wrong); err == nil {
		t.Fatal("closed a ticket against another drain generation")
	}
	for range 2 {
		r, err := p.resolve(ctx, q)
		if err != nil || r.Original.State != "HOLD" || r.Proof.Drain != model.Hash(proof) {
			t.Fatal(err, r)
		}
	}
	q.KV = model.Hash("changed")
	if _, err = p.resolve(ctx, q); err == nil {
		t.Fatal("accepted different proof")
	}
	if infer(p, "lost").Code != 202 {
		t.Fatal("request executed again")
	}
}
